package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/namespace"
	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

// ExportNamespaceSnapshot retains only the selected namespace's records. The
// source is immutable/offline; global format and applied marker are preserved.
// Publication is bounded by limits and never overwrites an existing target.
func ExportNamespaceSnapshot(ctx context.Context, source, namespaceID, destination string, limits SnapshotLimits) error {
	if !namespace.ValidID(namespaceID) {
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
			if _, err = to.CreateBucket(volumesBucket); err != nil {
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
		destinationBucket := volumesBucket
		flush := func() error {
			if len(pending) == 0 {
				return nil
			}
			err := output.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket(destinationBucket)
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
		if err := from.Bucket(volumesBucket).ForEach(func(k, v []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var volume DataVolume
			if err := json.Unmarshal(v, &volume); err != nil {
				return err
			}
			if volume.NamespaceID != namespaceID {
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
		if err := flush(); err != nil {
			return err
		}
		destinationBucket = objectsBucket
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
	if !namespace.ValidID(namespaceID) || maxBytes <= 0 {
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
	deletions := len(payloads)
	neededVolumes := make(map[string]bool)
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
		neededVolumes[r.DataVolumeID] = true
		return appendMutation(indexMutation{Key: key, Record: &r})
	}); err != nil {
		return nil, err
	}
	if len(keep) != 0 {
		return nil, errors.New("referenced placement root absent from selected image")
	}
	objectsEnd := len(payloads)
	if err := replacementVolumeMutations(ctx, current, selected, namespaceID, neededVolumes, appendMutation); err != nil {
		return nil, err
	}
	// The current scope's object deletions first drain its volume accounting.
	// Install the selected layouts with zero usage before replaying their
	// objects; normal Apply rebuilds exact counts while preserving other scopes.
	ordered := make([][]byte, 0, len(payloads))
	ordered = append(ordered, payloads[:deletions]...)
	ordered = append(ordered, payloads[objectsEnd:]...)
	ordered = append(ordered, payloads[deletions:objectsEnd]...)
	return ordered, nil
}

func replacementVolumeMutations(ctx context.Context, current, selected, namespaceID string, needed map[string]bool, appendMutation func(indexMutation) error) error {
	from, err := bolt.Open(selected, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer from.Close()
	previous, err := bolt.Open(current, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer previous.Close()
	ids := make([]string, 0, len(needed))
	for id := range needed {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return from.View(func(source *bolt.Tx) error {
		return previous.View(func(old *bolt.Tx) error {
			for _, id := range ids {
				if err := ctx.Err(); err != nil {
					return err
				}
				volume, err := volumeInTx(source, id)
				if err != nil {
					return err
				}
				if volume.NamespaceID != namespaceID {
					return errors.New("selected data volume belongs to another namespace")
				}
				volume.Objects, volume.EncodedBytes = 0, 0
				mutation := indexMutation{Volume: &volume}
				if raw := old.Bucket(volumesBucket).Get([]byte(id)); raw != nil {
					var currentVolume DataVolume
					if json.Unmarshal(raw, &currentVolume) != nil || validateVolume(currentVolume) != nil || currentVolume.NamespaceID != namespaceID {
						return errors.New("selected data volume conflicts with another namespace")
					}
					// Apply's preceding deletions rewrite nonempty volumes with
					// zero accounting. Already empty rows remain byte-identical.
					if currentVolume.Objects != 0 {
						currentVolume.Objects, currentVolume.EncodedBytes = 0, 0
						raw, err = json.Marshal(currentVolume)
						if err != nil {
							return err
						}
					}
					mutation.VolumeExpected = chunk.Hash(raw)
				}
				if err := appendMutation(mutation); err != nil {
					return err
				}
			}
			return nil
		})
	})
}
