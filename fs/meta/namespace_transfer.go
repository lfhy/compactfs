package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Backup protection pins are operational roots, not file history. Selective
// restore unions them so a later retained backup cannot lose its GC protection.
var backupProtectionBucket = []byte("\x00compactfs-backup-protections-v1")
var backupProtectionLifecycleBucket = []byte("\x00compactfs-backup-lifecycle-v1")

func backupOperationalBucket(bucket []byte) bool {
	return bytes.Equal(bucket, backupProtectionBucket) || bytes.Equal(bucket, backupProtectionLifecycleBucket)
}

// Buckets enumerates only a scope's local buckets, preserving unknown extension
// records while excluding the shared catalog and replication watermarks.
func (s scopedReadTx) Buckets(visit func([]byte) error) error {
	source, ok := s.tx.(BucketReadTx)
	if !ok {
		return errors.New("namespace image requires bucket discovery")
	}
	return source.Buckets(func(bucket []byte) error {
		if len(s.prefix) != 0 {
			if bytes.HasPrefix(bucket, s.prefix) {
				return visit(bucket[len(s.prefix):])
			}
			return nil
		}
		if bytes.HasPrefix(bucket, scopeBucketPrefix) || bytes.Equal(bucket, namespaceCatalogBucket) || bytes.Equal(bucket, replicatedMarkerBucket) {
			return nil
		}
		return visit(bucket)
	})
}

type readImageEngine struct{ db *bolt.DB }

func (e readImageEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.db.View(func(tx *bolt.Tx) error { return fn(boltReadTx{tx}) })
}
func (readImageEngine) Update(context.Context, func(Tx) error) error {
	return errors.New("image is read only")
}
func (readImageEngine) Close() error { return nil }

type namespaceImageSource struct{ Engine }

func (e namespaceImageSource) Snapshot(ctx context.Context, w io.Writer) error {
	return snapshotImage(ctx, e.Engine, w)
}

// ExportNamespaceImage publishes a standalone logical image of one namespace.
// The source must be an immutable checkpoint or an offline database. Global
// catalog/markers and every other namespace are excluded; histories and unknown
// local extension buckets are retained. The destination is never overwritten.
func ExportNamespaceImage(ctx context.Context, source, namespaceID, destination string) (ImageInfo, error) {
	db, err := bolt.Open(source, 0600, &bolt.Options{ReadOnly: true, Timeout: 100 * time.Millisecond})
	if err != nil {
		return ImageInfo{}, err
	}
	defer db.Close()
	engine := readImageEngine{db}
	if err := requireNamespace(ctx, engine, namespaceID); err != nil {
		return ImageInfo{}, err
	}
	scoped, err := Scope(engine, namespaceID)
	if err != nil {
		return ImageInfo{}, err
	}
	return Export(ctx, namespaceImageSource{scoped}, destination)
}
func requireNamespace(ctx context.Context, engine Engine, id string) error {
	names, err := ReadNamespaces(ctx, engine)
	if err != nil {
		return err
	}
	for _, known := range names {
		if known == id {
			return nil
		}
	}
	return errors.New("namespace not registered in source image")
}

// NamespaceReplacementMutations returns deterministic normal replication
// payloads which replace only one namespace. It does not mutate either source.
// The caller appends them under a fresh, inactive authority generation and only
// publishes the resulting directory after the complete batch succeeds.
// maxBytes bounds all returned payloads; maxPayload bounds each WAL entry.
func NamespaceReplacementMutations(ctx context.Context, current, selected, namespaceID string, maxBytes, maxPayload int) ([][]byte, error) {
	if maxBytes <= 0 || maxPayload < 1024 || maxPayload > maxBytes {
		return nil, errors.New("namespace mutation bounds required")
	}
	currentDB, err := bolt.Open(current, 0600, &bolt.Options{ReadOnly: true, Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	defer currentDB.Close()
	image, err := InspectBoltFile(ctx, selected)
	if err != nil {
		return nil, err
	}
	if image.StagedChunks != 0 {
		return nil, errors.New("namespace image depends on raw cache")
	}
	present, err := InspectBoltNamespace(ctx, current, namespaceID)
	if err != nil {
		return nil, err
	}
	if image.VolumeID != present.VolumeID || image.Format != present.Format {
		return nil, errors.New("replacement must preserve namespace volume identity and format")
	}
	selectedDB, err := bolt.Open(selected, 0600, &bolt.Options{ReadOnly: true, Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	defer selectedDB.Close()
	base := readImageEngine{currentDB}
	if err = requireNamespace(ctx, base, namespaceID); err != nil {
		return nil, err
	}
	scoped, err := Scope(base, namespaceID)
	if err != nil {
		return nil, err
	}
	prefix := scoped.(scopedView).scopePrefix()
	var payloads [][]byte
	var batch []replicatedOperation
	size, total := 0, 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		data, err := json.Marshal(replicatedBatch{Version: replicatedBatchVersion, Operations: batch})
		if err != nil {
			return err
		}
		if len(data) > maxPayload || len(data) > maxBytes-total {
			return errors.New("namespace replacement exceeds mutation size limit")
		}
		payloads = append(payloads, data)
		total += len(data)
		clear(batch)
		batch = batch[:0]
		size = 0
		return nil
	}
	appendOp := func(op replicatedOperation) error {
		estimate := (len(op.Bucket)+len(op.Key)+len(op.Value))*4/3 + 128
		if estimate > maxPayload {
			return errors.New("namespace record exceeds WAL payload limit")
		}
		if size+estimate > maxPayload {
			if err := flush(); err != nil {
				return err
			}
		}
		op.Bucket = bytes.Clone(op.Bucket)
		op.Key = bytes.Clone(op.Key)
		op.Value = bytes.Clone(op.Value)
		batch = append(batch, op)
		size += estimate
		return nil
	}
	walk := func(engine Engine, deleting bool, currentProtection ReadTx) error {
		return engine.View(ctx, func(tx ReadTx) error {
			discovery, ok := tx.(BucketReadTx)
			if !ok {
				return errors.New("namespace image requires bucket discovery")
			}
			return discovery.Buckets(func(bucket []byte) error {
				if deleting && backupOperationalBucket(bucket) {
					return nil
				}
				return tx.ForEach(bucket, nil, func(key, value []byte) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					if !deleting && currentProtection != nil && backupOperationalBucket(bucket) {
						old, err := currentProtection.Get(bucket, key)
						if err == nil {
							// Lifecycle bindings advance from active to published;
							// retain the current version during file rollback. Object
							// descriptors are immutable and must still match exactly.
							if bytes.Equal(bucket, backupProtectionBucket) && !bytes.Equal(old, value) {
								return errors.New("backup protection pin conflicts with current operational state")
							}
							return nil
						}
						if !errors.Is(err, ErrNotFound) {
							return err
						}
					}
					physical := append(bytes.Clone(prefix), bucket...)
					op := replicatedOperation{Bucket: physical, Key: key, Delete: deleting}
					if !deleting {
						op.Value = value
					}
					return appendOp(op)
				})
			})
		})
	}
	if err = walk(scoped, true, nil); err != nil {
		return nil, err
	}
	selectedScope, err := Scope(readImageEngine{selectedDB}, "")
	if err != nil {
		return nil, err
	}
	if err = scoped.View(ctx, func(current ReadTx) error { return walk(selectedScope, false, current) }); err != nil {
		return nil, err
	}
	if err = flush(); err != nil {
		return nil, err
	}
	return payloads, nil
}
