package clusterstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

// ExportNamespaceSnapshot retains only the selected namespace's records. The
// source is immutable/offline; global format and applied marker are preserved.
// Publication is bounded by limits and never overwrites an existing target.
func ExportNamespaceSnapshot(ctx context.Context, source, namespaceID, destination string, limits SnapshotLimits) error {
	if !cluster.ValidNamespaceID(namespaceID) {
		return errors.New("invalid namespace ID")
	}
	if _, err := CheckSnapshot(ctx, source, limits); err != nil {
		return err
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return err
	}
	if err := utils.MkdirAll(filepath.Dir(destination), 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(destination), ".placement-scope-*")
	if err != nil {
		return err
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if err = file.Close(); err != nil {
		return err
	}
	original, err := bolt.Open(source, 0600, &bolt.Options{ReadOnly: true, Timeout: 100 * time.Millisecond})
	if err != nil {
		return err
	}
	defer original.Close()
	output, err := bolt.Open(temporary, 0600, &bolt.Options{NoSync: true})
	if err != nil {
		return err
	}
	err = original.View(func(from *bolt.Tx) error {
		if err := output.Update(func(to *bolt.Tx) error {
			format, err := to.CreateBucket(formatBucket)
			if err != nil {
				return err
			}
			_, err = to.CreateBucket(objectsBucket)
			if err != nil {
				return err
			}
			if err = from.Bucket(formatBucket).ForEach(func(k, v []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return format.Put(k, v)
			}); err != nil {
				return err
			}
			return nil
		}); err != nil {
			return err
		}
		type entry struct{ k, v []byte }
		var pending []entry
		size := 0
		flush := func() error {
			if len(pending) == 0 {
				return nil
			}
			err := output.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(objectsBucket)
				for _, record := range pending {
					if err := b.Put(record.k, record.v); err != nil {
						return err
					}
				}
				return nil
			})
			clear(pending)
			pending = pending[:0]
			size = 0
			return err
		}
		if err := from.Bucket(objectsBucket).ForEach(func(k, v []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			id, _, err := splitScopedKey(string(k))
			if err != nil {
				return err
			}
			if id != namespaceID {
				return nil
			}
			pending = append(pending, entry{bytes.Clone(k), bytes.Clone(v)})
			size += len(k) + len(v) + 48
			if size >= 8<<20 {
				return flush()
			}
			return nil
		}); err != nil {
			return err
		}
		return flush()
	})
	if err == nil {
		err = output.Sync()
	}
	err = errors.Join(err, output.Close())
	if err != nil {
		return err
	}
	if _, err = CheckSnapshot(ctx, temporary, limits); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = os.Link(temporary, destination); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(destination))
}

// NamespaceReplacementMutations prepares normal per-object WAL records, first
// deleting the target's current objects and then restoring its selected image.
// It never edits other scopes or either input; maxBytes bounds all payloads.
func NamespaceReplacementMutations(ctx context.Context, current, selected, namespaceID string, limits SnapshotLimits, maxBytes int) ([][]byte, error) {
	return namespaceReplacementMutations(ctx, current, selected, namespaceID, limits, maxBytes, nil)
}

func namespaceReplacementMutations(ctx context.Context, current, selected, namespaceID string, limits SnapshotLimits, maxBytes int, keep map[string]bool) ([][]byte, error) {
	if !cluster.ValidNamespaceID(namespaceID) || maxBytes <= 0 {
		return nil, errors.New("namespace and mutation bound required")
	}
	var payloads [][]byte
	total := 0
	appendMutation := func(m indexMutation) error {
		m.Version = 1
		data, err := json.Marshal(m)
		if err != nil {
			return err
		}
		if len(data) > 64<<10 || len(data) > maxBytes-total {
			return errors.New("placement replacement exceeds mutation size limit")
		}
		payloads = append(payloads, data)
		total += len(data)
		return nil
	}
	if err := WalkSnapshotRecords(ctx, current, limits, func(key string, r Record) error {
		if r.Descriptor.NamespaceID != namespaceID {
			return nil
		}
		return appendMutation(indexMutation{Key: key, Delete: true})
	}); err != nil {
		return nil, err
	}
	if err := WalkSnapshotRecords(ctx, selected, limits, func(key string, r Record) error {
		if r.Descriptor.NamespaceID != namespaceID {
			return errors.New("selected placement image contains another namespace")
		}
		if keep != nil {
			if !keep[key] {
				return nil
			}
			delete(keep, key)
		}
		return appendMutation(indexMutation{Key: key, Record: &r})
	}); err != nil {
		return nil, err
	}
	if len(keep) != 0 {
		return nil, errors.New("referenced placement root absent from selected image")
	}
	return payloads, nil
}
