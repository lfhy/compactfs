package meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

type BoltInspection struct {
	VolumeID       string
	Format         fsformat.Volume
	StagedChunks   int64
	Entries        int
	HistoryEntries int
	References     []chunk.Ref
}

type readOnlyBolt struct{ db *bolt.DB }

func (r readOnlyBolt) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.db.View(func(tx *bolt.Tx) error { return fn(boltReadTx{tx}) })
}
func (readOnlyBolt) Update(context.Context, func(Tx) error) error {
	return errors.New("read-only metadata image")
}
func (readOnlyBolt) Close() error { return nil }

// StagedBoltReferences enumerates local-cache dependencies of a freshly
// generated snapshot; full page/namespace validation is done before publishing.
func StagedBoltReferences(ctx context.Context, filename string) ([]chunk.Ref, error) {
	db, err := bolt.Open(filename, 0o600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var refs []chunk.Ref
	seen := make(map[string]bool)
	err = db.View(func(tx *bolt.Tx) error {
		return (boltReadTx{tx}).ForEach([]byte(chunksBucket), nil, func(_, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			ref, err := decodeChunkRef(value)
			if err != nil {
				return err
			}
			if ref.Codec == chunk.StagedCodec && !seen[ref.Hash] {
				refs = append(refs, ref)
				seen[ref.Hash] = true
			}
			return nil
		})
	})
	return refs, err
}

// InspectBoltFile checks bbolt pages, the namespace, format marker, codecs and
// the volume ID without creating or modifying a database.
func InspectBoltFile(ctx context.Context, filename string) (BoltInspection, error) {
	return inspectBoltNamespace(ctx, filename, "", false)
}

// InspectBoltFileEmpty reports whether filename is a structurally valid bbolt
// database with no top-level buckets. A product process that opened a fresh
// metadata path but stopped before EnsureFormat leaves exactly this shape. The
// check is deliberately format-agnostic but requires a valid bbolt image and
// zero buckets, so a legacy image with any data is never classified as empty.
// It never initializes, repairs or writes the file.
func InspectBoltFileEmpty(ctx context.Context, filename string) (bool, error) {
	if ctx == nil {
		return false, errors.New("empty bbolt inspection requires context")
	}
	if err := precheckBoltImage(ctx, filename, 0, false); err != nil {
		return false, fmt.Errorf("inspect empty bbolt image: %w", err)
	}
	db, err := bolt.Open(filename, 0o600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return false, fmt.Errorf("open empty bbolt image: %w", err)
	}
	defer db.Close()
	empty := true
	err = db.View(func(tx *bolt.Tx) error {
		var first error
		for checkErr := range tx.Check() {
			if first == nil {
				first = checkErr
			}
		}
		if first != nil {
			return first
		}
		return tx.ForEach(func(_ []byte, _ *bolt.Bucket) error {
			empty = false
			return nil
		})
	})
	if err != nil {
		return false, fmt.Errorf("validate empty bbolt image: %w", err)
	}
	return empty, nil
}

// InspectBoltNamespace validates one namespace view and the complete scope
// catalog without changing the image. Nondefault views require catalog entries.
func InspectBoltNamespace(ctx context.Context, filename, namespaceID string) (BoltInspection, error) {
	return inspectBoltNamespace(ctx, filename, namespaceID, true)
}

func inspectBoltNamespace(ctx context.Context, filename, namespaceID string, shared bool) (result BoltInspection, err error) {
	db, base, names, err := inspectBoltImage(ctx, filename, false)
	if err != nil {
		return result, err
	}
	defer db.Close()
	if !shared && len(names) > 1 {
		return result, errors.New("shared namespace metadata requires all-namespace backup or maintenance")
	}
	present := false
	for _, id := range names {
		present = present || id == namespaceID
	}
	if !present {
		return result, errors.New("namespace absent from metadata catalog")
	}
	var manifestSlots uint64
	if err := preflightNamespaceAllocations(ctx, base, namespaceID, &manifestSlots, defaultNamespaceManifestSlots); err != nil {
		return result, err
	}
	return inspectNamespaceEngine(ctx, base, namespaceID)
}

// inspectBoltImage performs the page and scope-catalog checks shared by every
// offline image reader. canonical rejects preallocated pages beyond the bbolt
// high-water mark; maintenance inspection permits them for an existing DB.
// The caller owns the returned database handle.
func inspectBoltImage(ctx context.Context, filename string, canonical bool) (db *bolt.DB, base Engine, names map[string]string, err error) {
	defer func() {
		if value := recover(); value != nil {
			if db != nil {
				_ = db.Close()
			}
			db, base, names, err = nil, nil, nil, fmt.Errorf("corrupt bbolt metadata: %v", value)
		}
	}()
	if err = precheckBoltImage(ctx, filename, 0, canonical); err != nil {
		return nil, nil, nil, err
	}
	db, err = bolt.Open(filename, 0o600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return nil, nil, nil, err
	}
	if err = db.View(func(tx *bolt.Tx) error {
		var first error
		for checkErr := range tx.Check() {
			if first == nil {
				first = checkErr
			}
		}
		if first != nil {
			return first
		}
		return ctx.Err()
	}); err != nil {
		_ = db.Close()
		return nil, nil, nil, err
	}
	base = readOnlyBolt{db}
	names, err = ReadNamespaces(ctx, base)
	if err != nil {
		_ = db.Close()
		return nil, nil, nil, err
	}
	ids := make(map[string]bool, len(names))
	for _, id := range names {
		ids[id] = true
	}
	if err = db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(bucket []byte, _ *bolt.Bucket) error {
			if !bytes.HasPrefix(bucket, []byte("\x00compactfs-scope-")) {
				return nil
			}
			if !bytes.HasPrefix(bucket, scopeBucketPrefix) {
				return errors.New("unsupported metadata scope format")
			}
			tail := bucket[len(scopeBucketPrefix):]
			if len(tail) < 2 {
				return errors.New("invalid scoped metadata bucket")
			}
			n := int(tail[0])<<8 | int(tail[1])
			if n == 0 || len(tail) <= 2+n || !ids[string(tail[2:2+n])] {
				return errors.New("metadata bucket belongs to an unknown namespace")
			}
			return nil
		})
	}); err != nil {
		_ = db.Close()
		return nil, nil, nil, err
	}
	return db, base, names, nil
}

const defaultNamespaceManifestSlots = uint64(1_000_000)

// preflightNamespaceAllocations bounds sparse manifest expansion before
// EngineStore.Load materializes index+1 slots. It also rejects chunk data
// embedded in the canonical entry metadata bucket and accounts history
// manifests against the same global manifest budget.
func preflightNamespaceAllocations(ctx context.Context, base Engine, namespaceID string, spent *uint64, limit uint64) error {
	engine, err := Scope(base, namespaceID)
	if err != nil {
		return err
	}
	return engine.View(ctx, func(tx ReadTx) error {
		if err := tx.ForEach([]byte(entriesBucket), nil, func(_, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			chunks, err := mutationSnapshotEntrySlots(value)
			if err != nil {
				return err
			}
			if chunks != 0 {
				return errors.New("noncanonical inline namespace chunks")
			}
			return nil
		}); err != nil {
			return err
		}
		high := make(map[uint64]uint64)
		manifests := uint64(0)
		if err := tx.ForEach([]byte(chunksBucket), nil, func(key, _ []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			inode, index, err := decodeChunkKey(key)
			if err != nil {
				return err
			}
			manifests++
			if manifests > limit {
				return errors.New("snapshot manifest record limit")
			}
			if index >= limit {
				return errors.New("snapshot manifest slot limit")
			}
			n := index + 1
			if n > high[inode] {
				delta := n - high[inode]
				if *spent > limit || delta > limit-*spent {
					return errors.New("snapshot manifest slot limit")
				}
				*spent += delta
				high[inode] = n
			}
			return nil
		}); err != nil {
			return err
		}
		return tx.ForEach([]byte(historyBucket), nil, func(_, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			n, err := mutationSnapshotHistorySlots(value)
			if err != nil {
				return err
			}
			if *spent > limit || n > limit-*spent {
				return errors.New("snapshot history manifest slot limit")
			}
			*spent += n
			return nil
		})
	})
}

// inspectNamespaceEngine validates one namespace through an already opened
// engine or page-checked image. It never mutates the source.
func inspectNamespaceEngine(ctx context.Context, base Engine, namespaceID string) (result BoltInspection, err error) {
	defer func() {
		if value := recover(); value != nil {
			result = BoltInspection{}
			err = fmt.Errorf("corrupt metadata namespace: %v", value)
		}
	}()
	engine, err := Scope(base, namespaceID)
	if err != nil {
		return result, err
	}
	volume, found, err := ReadFormat(ctx, engine)
	if err != nil {
		return result, err
	}
	if !found {
		return result, ErrLegacyVolume
	}
	result.Format = volume
	snapshot, err := (&EngineStore{Engine: engine}).Load(ctx)
	if err != nil {
		return result, err
	}
	if err := snapshot.Validate(); err != nil {
		return result, err
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		id, err := tx.Get([]byte(stateBucket), []byte(stateVolumeID))
		if err != nil {
			return err
		}
		result.VolumeID = string(id)
		return nil
	}); err != nil {
		return result, err
	}
	if !validVolumeID(result.VolumeID) {
		return result, errors.New("invalid snapshot volume ID")
	}
	if _, active, err := (&EngineStore{Engine: engine}).ActiveHistoryJournal(ctx); err != nil {
		return result, err
	} else if active {
		return result, errors.New("snapshot has an unconsumed history journal; sync through core before export/backup")
	}
	result.Entries = len(snapshot.Entries)
	seen := make(map[chunk.Ref]bool)
	checkRefs := func(entry Entry, history bool) error {
		for _, ref := range entry.Chunks {
			if ref.Hash == "" {
				if ref != (chunk.Ref{}) {
					return errors.New("invalid sparse snapshot reference")
				}
				continue
			}
			if _, err := chunk.Key(ref.Hash); err != nil {
				return err
			}
			if ref.RawSize <= 0 || uint64(ref.RawSize) > volume.ChunkSize || ref.StoredSize < 0 {
				return errors.New("invalid snapshot chunk size")
			}
			if ref.Codec == chunk.StagedCodec {
				if history {
					return errors.New("history depends on local raw cache")
				}
				result.StagedChunks++
			} else if _, ok := chunk.LookupCodec(ref.Codec); !ok {
				return fmt.Errorf("unknown snapshot codec %q", ref.Codec)
			}
			leaves, err := chunk.LeafRefs(ref)
			if err != nil {
				return err
			}
			for _, leaf := range leaves {
				if !seen[leaf] {
					result.References = append(result.References, leaf)
					seen[leaf] = true
				}
			}
		}
		return nil
	}
	for _, entry := range snapshot.Entries {
		if entry.Inode >= snapshot.NextInode {
			return result, errors.New("snapshot next inode does not exceed existing inodes")
		}
		if err := checkRefs(entry, false); err != nil {
			return result, err
		}
	}
	if err := (&EngineStore{Engine: engine}).WalkHistory(ctx, func(v HistoryVersion) error {
		if v.Entry.Inode >= snapshot.NextInode {
			return errors.New("history inode exceeds allocator")
		}
		result.HistoryEntries++
		entry := v.Entry
		entry.Chunks = v.References()
		return checkRefs(entry, true)
	}); err != nil {
		return result, fmt.Errorf("invalid history: %w", err)
	}

	return result, nil
}

// RewriteBoltReferences rewrites references in an OFFLINE snapshot only. The
// callback resolves local raw references into immutable backend objects.
func RewriteBoltReferences(ctx context.Context, filename string, fn func(chunk.Ref) (chunk.Ref, error)) error {
	db, err := bolt.Open(filename, 0o600, &bolt.Options{Timeout: time.Second, NoFreelistSync: true})
	if err != nil {
		return err
	}
	defer db.Close()
	names, err := ReadNamespaces(ctx, readOnlyBolt{db})
	if err != nil {
		return err
	}
	if len(names) > 1 {
		return errors.New("shared namespace metadata requires all-namespace maintenance")
	}
	type change struct {
		key []byte
		ref chunk.Ref
	}
	var changes []change
	if err := db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(chunksBucket))
		if bucket == nil {
			return nil
		}
		return bucket.ForEach(func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			ref, err := decodeChunkRef(value)
			if err != nil {
				return err
			}
			if ref.Codec == chunk.StagedCodec {
				changes = append(changes, change{key: append([]byte(nil), key...), ref: ref})
			}
			return nil
		})
	}); err != nil {
		return err
	}
	for start := 0; start < len(changes); start += 256 {
		end := start + 256
		if end > len(changes) {
			end = len(changes)
		}
		for i := start; i < end; i++ {
			changes[i].ref, err = fn(changes[i].ref)
			if err != nil {
				return err
			}
		}
		if err := db.Update(func(tx *bolt.Tx) error {
			for _, item := range changes[start:end] {
				if err := ctx.Err(); err != nil {
					return err
				}
				value, err := encodeChunkRef(item.ref)
				if err != nil {
					return err
				}
				if err := tx.Bucket([]byte(chunksBucket)).Put(item.key, value); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return db.Sync()
}

// CompactBoltFile reclaims free pages into a new file and atomically replaces
// the original. The caller must hold storage ownership and stop every opener.
// A pre-compact copy is retained until explicitly removed by the operator.
func CompactBoltFile(ctx context.Context, filename string) (previous string, err error) {
	if _, err := InspectBoltFile(ctx, filename); err != nil {
		return "", err
	}
	source, err := bolt.Open(filename, 0o600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return "", err
	}
	defer source.Close()
	file, err := os.CreateTemp(filepath.Dir(filename), ".compactfs-compact-*.db")
	if err != nil {
		return "", err
	}
	temporary := file.Name()
	_ = file.Close()
	defer os.Remove(temporary)
	dest, err := bolt.Open(temporary, 0o600, &bolt.Options{NoFreelistSync: true})
	if err != nil {
		return "", err
	}
	err = bolt.Compact(dest, source, 64<<20)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = dest.Sync()
	}
	err = errors.Join(err, dest.Close(), source.Close())
	if err != nil {
		return "", err
	}
	if _, err := InspectBoltFile(ctx, temporary); err != nil {
		return "", err
	}
	return installBoltFile(ctx, temporary, filename, "pre-compact")
}

func installBoltFile(ctx context.Context, temporary, destination, reason string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	previous := ""
	if info, err := os.Lstat(destination); err == nil {
		if !info.Mode().IsRegular() {
			return "", errors.New("metadata destination must be a regular file")
		}
		previous = destination + "." + reason + "-" + time.Now().UTC().Format("20060102T150405.000000000")
		// Linking first preserves rollback without a crash window in which the
		// original pathname disappears. The subsequent Rename is atomic.
		if err := os.Link(destination, previous); err != nil {
			return "", fmt.Errorf("preserve previous metadata: %w", err)
		}
		if err := utils.SyncDir(filepath.Dir(destination)); err != nil {
			return previous, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := os.Rename(temporary, destination); err != nil {
		return previous, err
	}
	return previous, utils.SyncDir(filepath.Dir(destination))
}

// RestoreBoltBackup restores a selected standalone snapshot after checking its
// SHA-256, pages, namespace, volume ID, and the existence of its backend objects.
// An existing database is preserved; the caller holds the storage ownership lock.
func RestoreBoltBackup(ctx context.Context, objects backend.Backend, info BackupInfo, destination string) (string, error) {
	if objects == nil || !validVolumeID(info.VolumeID) || len(info.SHA256) != 64 {
		return "", errors.New("invalid metadata backup selection")
	}
	if err := utils.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
		return "", err
	}
	file, err := os.CreateTemp(filepath.Dir(destination), ".compactfs-rebuild-*.db")
	if err != nil {
		return "", err
	}
	defer file.Close()
	defer os.Remove(file.Name())
	input, err := objects.Get(ctx, info.Key)
	if err != nil {
		return "", err
	}
	defer input.Close()
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(file, hash), contextReader{ctx, input})
	if err != nil {
		return "", err
	}
	if size != info.Size || hex.EncodeToString(hash.Sum(nil)) != info.SHA256 {
		return "", errors.New("metadata backup checksum or size mismatch")
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	inspection, err := InspectBoltFile(ctx, file.Name())
	if err != nil {
		return "", err
	}
	if inspection.VolumeID != info.VolumeID || inspection.StagedChunks != 0 {
		return "", errors.New("backup belongs to another volume or depends on local raw cache")
	}
	for _, ref := range inspection.References {
		key, err := chunk.Key(ref.Hash)
		if err != nil {
			return "", err
		}
		if _, err := objects.Stat(ctx, key); err != nil {
			return "", fmt.Errorf("backup chunk %s unavailable: %w", ref.Hash, err)
		}
	}
	return installBoltFile(ctx, file.Name(), destination, "pre-rebuild")
}
