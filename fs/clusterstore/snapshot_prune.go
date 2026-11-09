package clusterstore

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	bolt "go.etcd.io/bbolt"
)

// SnapshotPruneMutations returns deterministic CAS deletes for image records
// outside keepKeys. The input must be immutable/offline. Apply these only in an
// unpublished restore WAL, retaining its native authority marker and prefix;
// deleting native rows without a WAL suffix would reintroduce them on replay.
func SnapshotPruneMutations(ctx context.Context, image string, keepKeys []string, limits SnapshotLimits, maxBytes int) ([][]byte, error) {
	limits, err := snapshotLimits(limits)
	if err != nil {
		return nil, err
	}
	if maxBytes < 1 || len(keepKeys) > limits.MaxRecords {
		return nil, errors.New("bounded snapshot prune roots required")
	}
	keep := make(map[string]bool, len(keepKeys))
	for _, key := range keepKeys {
		if _, _, err := splitScopedKey(key); err != nil {
			return nil, err
		}
		if keep[key] {
			return nil, errors.New("duplicate snapshot prune root")
		}
		keep[key] = true
	}
	if _, err = CheckSnapshot(ctx, image, limits); err != nil {
		return nil, err
	}
	db, err := bolt.Open(image, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var payloads [][]byte
	total := 0
	err = db.View(func(tx *bolt.Tx) error {
		validator := &Store{storeState: &storeState{cfg: Config{MaxObjectBytes: limits.MaxObjectBytes}}}
		_, err := walkRecords(ctx, tx, validator, limits.MaxRecords, func(key string, _ Record) error {
			if keep[key] {
				delete(keep, key)
				return nil
			}
			payload, err := json.Marshal(indexMutation{Version: 1, Key: key, Delete: true, Expected: chunk.Hash(tx.Bucket(objectsBucket).Get([]byte(key)))})
			if err != nil {
				return err
			}
			if len(payload) > 64<<10 || len(payload) > maxBytes-total {
				return errors.New("snapshot prune exceeds mutation size limit")
			}
			total += len(payload)
			payloads = append(payloads, payload)
			return nil
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	if len(keep) != 0 {
		return nil, errors.New("snapshot prune root absent from image")
	}
	return payloads, nil
}

// NamespaceReferencedReplacementMutations restores only the selected scope's
// referenced records. Other current scopes remain byte-for-byte untouched.
func NamespaceReferencedReplacementMutations(ctx context.Context, current, selected, namespaceID string, keepKeys []string, limits SnapshotLimits, maxBytes int) ([][]byte, error) {
	var err error
	limits, err = snapshotLimits(limits)
	if err != nil {
		return nil, err
	}
	if len(keepKeys) > limits.MaxRecords || maxBytes < 1 {
		return nil, errors.New("bounded referenced replacement roots required")
	}
	keep := make(map[string]bool, len(keepKeys))
	for _, key := range keepKeys {
		id, _, err := splitScopedKey(key)
		if err != nil || id != namespaceID {
			return nil, errors.New("referenced replacement root outside selected namespace")
		}
		if keep[key] {
			return nil, errors.New("duplicate referenced replacement root")
		}
		keep[key] = true
	}
	return namespaceReplacementMutations(ctx, current, selected, namespaceID, limits, maxBytes, keep)
}
