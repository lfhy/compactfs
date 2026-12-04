package auth

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// MaterializeAuthorityCheckpoint writes a new offline raw Auth database from
// the original CPFSANS section of a complete Authority image. Every native
// record byte, signing key, retired credential, revocation and applied payload
// hash is retained; no Server is started, seeded or advanced to a new generation.
// The caller must independently authenticate the source and fence/stop owners.
// Image integrity and this local checkpoint grant no serving or fencing rights.
//
// The parent directory must already exist. Existing targets, including exact
// retries, are refused. Publication uses a synced/closed 0600 same-parent file
// and an atomic no-replace Link, followed by owned-temp removal and parent Sync.
// An error after Link keeps the final file and returns zero CheckpointInfo: the
// operator must inspect that artifact and explicitly recover its durability,
// never overwrite it or infer that an error means no publication occurred.
func MaterializeAuthorityCheckpoint(ctx context.Context, image authority.AuthoritySnapshotImage, path string, identity cluster.Config) (CheckpointInfo, error) {
	return materializeAuthorityCheckpoint(ctx, image, path, identity, nil, utils.SyncDir)
}

// The per-call private hooks expose only local publication fault boundaries to
// tests. Production supplies no beforeLink hook and the original SyncDir.
func materializeAuthorityCheckpoint(ctx context.Context, image authority.AuthoritySnapshotImage, path string, identity cluster.Config, beforeLink func() error, syncDirectory func(string) error) (info CheckpointInfo, err error) {
	defer func() {
		if err != nil {
			info = CheckpointInfo{}
		}
	}()
	if ctx == nil {
		return info, errors.New("Auth checkpoint context required")
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}
	if path == "" {
		return info, errors.New("new Auth checkpoint path required")
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return info, err
	}
	if err = rejectSymlinks(path); err != nil {
		return info, err
	}
	if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
		if statErr == nil {
			statErr = os.ErrExist
		}
		return info, statErr
	}
	parent := filepath.Dir(path)
	parentInfo, err := os.Stat(parent)
	if err != nil {
		return info, err
	}
	if !parentInfo.IsDir() {
		return info, errors.New("Auth checkpoint parent must be an existing directory")
	}
	if syncDirectory == nil {
		return info, errors.New("Auth checkpoint directory sync required")
	}
	if err = identity.Validate(); err != nil {
		return info, err
	}
	if identity.Role != "auth" || identity.NodeID != NodeID || identity.AuthEpoch == 0 {
		return info, errors.New("exact Auth signing identity required for checkpoint")
	}
	// Config.Validate checks role shape; this pure constructor also validates
	// key lengths and independent key purposes without opening native state.
	if _, err = identity.Authority(); err != nil {
		return info, err
	}
	if err = authority.ValidateAuthoritySnapshotImage(image); err != nil {
		return info, err
	}
	if image.ClusterID != identity.ClusterID || len(image.Domains) != 1 || len(image.DomainApplied) != 1 {
		return info, errors.New("Auth checkpoint requires its cluster and only the Auth native domain")
	}
	cut := image.Domains[0]
	if err = validateAuthSnapshotCut(cut); err != nil {
		return info, err
	}
	if cut.Applied == 0 || cut.Applied > uint64(len(image.Journal)) {
		return info, errors.New("Auth checkpoint requires a nonzero journal-bound native marker")
	}
	entry := image.Journal[cut.Applied-1]
	if entry.Sequence != cut.Applied || entry.Domain != "auth" || entry.Decision != "commit" {
		return info, errors.New("Auth checkpoint marker is not the exact committed Auth journal entry")
	}
	expectedHash := xxh3.Hash128(entry.Payload).Bytes()
	tables, err := decodeAuthAuthoritySnapshot(cut.Payload)
	if err != nil {
		return info, err
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}

	file, err := os.CreateTemp(parent, ".auth-authority-checkpoint-*")
	if err != nil {
		return info, err
	}
	temporary := file.Name()
	defer func() {
		if temporary == "" {
			return
		}
		removeErr := os.Remove(temporary)
		if !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, removeErr)
		}
	}()
	chmodErr := file.Chmod(0600)
	if err = errors.Join(chmodErr, file.Close()); err != nil {
		return info, err
	}
	db, err := bolt.Open(temporary, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return info, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for table, name := range authSnapshotBuckets {
			bucket, createErr := tx.CreateBucket(name)
			if createErr != nil {
				return createErr
			}
			for _, row := range tables[table] {
				if err := ctx.Err(); err != nil {
					return err
				}
				// Put the original Gob bytes. Re-encoding would change producer
				// type IDs/map order and lose the original record provenance.
				if err := bucket.Put(row.key, row.value); err != nil {
					return err
				}
			}
		}
		snapshot, err := validateAuthSnapshotState(ctx, tx)
		if err != nil {
			return err
		}
		generation := snapshot.header.Generation
		if generation.ClusterID != identity.ClusterID || generation.Epoch != identity.AuthEpoch || generation.Incarnation != identity.Incarnation ||
			snapshot.header.MetaNodeID != identity.MetaNodeID || !sameSeedNodeKeys(snapshot.header.NodeKeys, identity.NodeKeys) {
			return errors.New("Auth checkpoint signing generation, metadata identity or signing keys differ")
		}
		var marker appliedRecord
		if err := decodeRecord(tx.Bucket(metaBucket).Get(appliedKey), &marker); err != nil {
			return err
		}
		if snapshot.sequence != cut.Applied || marker.Sequence != cut.Applied || marker.Hash != expectedHash {
			return errors.New("Auth checkpoint native sequence or original payload hash differs from the Authority journal")
		}
		return ctx.Err()
	})
	if err == nil {
		info.Sequence = cut.Applied
		info.Digest, err = (&Server{db: db}).ReplicationDigest(ctx)
	}
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		return info, err
	}
	if beforeLink != nil {
		if err = beforeLink(); err != nil {
			return info, err
		}
	}
	if err = ctx.Err(); err != nil {
		return info, err
	}
	if err = os.Link(temporary, path); err != nil {
		return info, err
	}
	removeErr := os.Remove(temporary)
	if removeErr == nil {
		temporary = ""
	}
	// Attempt parent Sync even if temp removal fails or cancellation arrives
	// after publication. The final file is never removed on these error paths.
	err = errors.Join(removeErr, syncDirectory(parent), ctx.Err())
	if err != nil {
		return info, fmt.Errorf("Auth checkpoint published; durable completion failed: %w", err)
	}
	return info, nil
}
