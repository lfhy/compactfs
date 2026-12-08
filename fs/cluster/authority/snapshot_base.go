package authority

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// InspectSnapshotForConfig validates the source-independent identity of a v2
// CPFSAUS1 snapshot without comparing it to this node's retained journal. It is
// intended for a follower that will install the committed prefix before Raft
// starts. Domain payload semantics remain the caller's responsibility.
func InspectSnapshotForConfig(ctx context.Context, cfg Config, snapshot raft.Snapshot) (LocalSnapshotInfo, error) {
	header, image, err := inspectSnapshotForConfig(cfg, snapshot)
	if err != nil {
		return LocalSnapshotInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return LocalSnapshotInfo{}, err
	}
	info := LocalSnapshotInfo{
		Generation: header.RaftGeneration, LastIncludedIndex: header.LastIncludedIndex,
		LastIncludedTerm: header.LastIncludedTerm, Commit: header.RaftCommit, Applied: header.RaftApplied,
		Authority: header.Authority, Journal: cloneSnapshotEntries(image.Journal), Domains: cloneSnapshotDomains(image.Domains),
	}
	return info, nil
}

func inspectSnapshotForConfig(cfg Config, snapshot raft.Snapshot) (localSnapshotHeader, AuthoritySnapshotImage, error) {
	var header localSnapshotHeader
	var zero AuthoritySnapshotImage
	engine, engineErr := configuredConsensusEngine(cfg)
	if engineErr != nil {
		return header, zero, engineErr
	}
	if engine != weightedConsensusEngine || cfg.ClusterID == "" || cfg.NodeID == "" || cfg.PeerNodeID == "" || cfg.NodeID == cfg.PeerNodeID ||
		cfg.Incarnation == "" || cfg.Epoch == 0 || (cfg.Role != Leader && cfg.Role != Follower) {
		return header, zero, errors.New("snapshot base install requires a complete weighted authority identity")
	}
	header, image, err := decodeLocalSnapshotImage(snapshot.Payload)
	if err != nil {
		return header, zero, err
	}
	if header.ClusterID != cfg.ClusterID || header.PeerNodeID != cfg.PeerNodeID ||
		header.Incarnation != cfg.Incarnation || header.Epoch != cfg.Epoch || header.Consensus != "weighted-raft" ||
		header.NodeID == "" || header.NodeID == header.PeerNodeID ||
		header.RaftGeneration != snapshot.Generation || header.LastIncludedIndex != snapshot.LastIncludedIndex ||
		header.LastIncludedTerm != snapshot.LastIncludedTerm || header.RaftCommit != snapshot.Commit ||
		header.RaftApplied != snapshot.Applied || snapshot.Generation == 0 || snapshot.LastIncludedIndex == 0 ||
		snapshot.LastIncludedTerm == 0 || snapshot.Applied != snapshot.LastIncludedIndex || snapshot.Commit < snapshot.Applied {
		return header, zero, errors.New("snapshot base identity or Raft prefix mismatch")
	}
	source := header.Authority
	if source.Version != Version || source.ClusterID != cfg.ClusterID || source.NodeID != header.NodeID ||
		source.PeerNodeID != cfg.PeerNodeID || source.Incarnation != cfg.Incarnation || source.Epoch != cfg.Epoch ||
		source.Consensus != "weighted-raft" || source.Role != Follower ||
		source.Last != source.Committed || source.Applied != source.Committed || source.Last != uint64(len(image.Journal)) ||
		source.Pending || source.Ready || source.Active || source.Term != 0 || source.LeaderID != "" ||
		source.Activation != 0 || source.VotingReady || source.FenceID != "" {
		return header, zero, errors.New("invalid source Authority snapshot state")
	}
	if image.SourceNodeID != header.NodeID || image.SourceIncarnation != header.Incarnation ||
		image.SourceEpoch != header.Epoch || image.Applied != source.Applied || image.HeadHash != source.HeadHash {
		return header, zero, errors.New("neutral Authority image differs from its CPFSAUS1 wrapper")
	}
	return header, image, nil
}

// InstallSnapshotBase reconstructs this inactive Authority's application
// journal from a v2 CPFSAUS1 snapshot and opens a fresh v2 database only after
// complete identity, hash-chain and source-status validation. A previous
// database is retained as a unique hard-link backup and is never overwritten.
// The visible target is replaced by one atomic rename, so a crash cannot leave
// the authority pathname absent. It cannot run while Raft or a native domain is
// registered.
func InstallSnapshotBase(ctx context.Context, cfg Config, snapshot raft.Snapshot) (backup string, err error) {
	engine, err := configuredConsensusEngine(cfg)
	if err != nil {
		return "", err
	}
	if engine != weightedConsensusEngine {
		return "", fmt.Errorf("%w: CPFSAUS1 snapshot base requires %s/v%d",
			ErrEngineIdentity, weightedConsensusEngine.ID, weightedConsensusEngine.Version)
	}
	_, image, err := inspectSnapshotForConfig(cfg, snapshot)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := utils.MkdirAll(cfg.Directory, 0700); err != nil {
		return "", err
	}
	if err := ensureConsensusEngineOwnership(cfg.Directory, engine, &cfg); err != nil {
		return "", err
	}
	target := filepath.Join(cfg.Directory, filename)
	existing, exists, err := inspectExistingAuthorityBase(target, cfg)
	if err != nil {
		return "", err
	}
	if exists {
		targetCut := image.Applied
		if existing.Committed > targetCut {
			return "", fmt.Errorf("local authority committed prefix %d is ahead of snapshot base %d", existing.Committed, targetCut)
		}
		if err := verifyExistingAuthorityPrefix(ctx, target, existing, image.Journal, targetCut); err != nil {
			return "", err
		}
		if existing.Last == targetCut && existing.Committed == targetCut && existing.Applied == targetCut {
			// A previous rename can have reached the exact cut before its
			// directory fsync failed or the process exited. Retry the directory
			// barrier before declaring this installation durable.
			return "", utils.SyncDir(cfg.Directory)
		}
	}

	temp, err := prepareSnapshotBaseDatabase(ctx, cfg, image)
	if err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			_ = os.Remove(temp)
		}
	}()
	if err = ctx.Err(); err != nil {
		return "", err
	}
	if exists {
		backup, err = uniqueAuthorityInstallPath(target, "backup")
		if err != nil {
			return "", err
		}
		// Keep the old target visible and immutable while making a second
		// directory entry for its inode durable. The following rename then has no
		// interval in which the authority pathname does not exist.
		if err = os.Link(target, backup); err != nil {
			return "", err
		}
		if err = utils.SyncDir(cfg.Directory); err != nil {
			return backup, err
		}
	}
	if err = ctx.Err(); err != nil {
		return backup, err
	}
	if err = os.Rename(temp, target); err != nil {
		// A failed rename leaves the visible target unchanged. The durable
		// backup hard link is retained for inspection and recovery.
		return backup, err
	}
	if err = utils.SyncDir(cfg.Directory); err != nil {
		return backup, err
	}
	return backup, nil
}

// OpenWithSnapshot installs a v2 pending Raft snapshot as the Authority base
// before opening the database. It is intended for startup after the Raft
// engine has validated a durable pending snapshot and before native databases
// or participants are opened.
func OpenWithSnapshot(ctx context.Context, cfg Config, snapshot *raft.Snapshot) (*Authority, error) {
	if snapshot == nil {
		return Open(cfg)
	}
	if _, err := InstallSnapshotBase(ctx, cfg, *snapshot); err != nil {
		return nil, err
	}
	return Open(cfg)
}

func inspectExistingAuthorityBase(path string, cfg Config) (Status, bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return Status{}, false, nil
	}
	if err != nil {
		return Status{}, false, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return Status{}, false, errors.New("authority snapshot target must be a regular non-symlink file")
	}
	status, err := inspectSnapshotFile(path)
	if err != nil {
		return Status{}, false, fmt.Errorf("inspect existing authority base: %w", err)
	}
	if status.ClusterID != cfg.ClusterID || status.NodeID != cfg.NodeID || status.PeerNodeID != cfg.PeerNodeID ||
		status.Incarnation != cfg.Incarnation || status.Epoch != cfg.Epoch || status.Role != cfg.Role ||
		status.Consensus != "weighted-raft" {
		return Status{}, false, errors.New("existing authority base identity differs from the destination")
	}
	return status, true, nil
}

func verifyExistingAuthorityPrefix(ctx context.Context, path string, status Status, journal []Entry, target uint64) error {
	limit := status.Committed
	if limit > target {
		limit = target
	}
	if limit == 0 {
		return nil
	}
	if limit > uint64(len(journal)) {
		return errors.New("existing authority prefix exceeds the snapshot journal")
	}
	return withAuthoritySnapshotFile(path, func(db *bolt.DB) error {
		return db.View(func(tx *bolt.Tx) error {
			bucket := tx.Bucket(entriesBucket)
			if bucket == nil {
				return ErrSequence
			}
			for sequence := uint64(1); sequence <= limit; sequence++ {
				if err := ctx.Err(); err != nil {
					return err
				}
				value := bucket.Get(seqKey(sequence))
				if value == nil {
					return errors.New("existing authority prefix is missing a journal entry")
				}
				expected, err := json.Marshal(journal[sequence-1])
				if err != nil {
					return err
				}
				if !bytes.Equal(value, expected) {
					return fmt.Errorf("existing authority entry %d differs from the snapshot journal", sequence)
				}
			}
			return nil
		})
	})
}

func withAuthoritySnapshotFile(path string, fn func(*bolt.DB) error) error {
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: 0})
	if err != nil {
		return err
	}
	defer db.Close()
	return fn(db)
}

func prepareSnapshotBaseDatabase(ctx context.Context, cfg Config, image AuthoritySnapshotImage) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	temp, err := uniqueAuthorityInstallPath(filepath.Join(cfg.Directory, filename), "install")
	if err != nil {
		return "", err
	}
	db, err := bolt.Open(temp, 0600, &bolt.Options{Timeout: 0})
	if err != nil {
		return "", err
	}
	status := Status{
		Version: image.AuthorityVersion, ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, PeerNodeID: cfg.PeerNodeID,
		Incarnation: cfg.Incarnation, Epoch: cfg.Epoch, Role: cfg.Role,
		Last: image.Last, Committed: image.Committed, Applied: image.Applied, HeadHash: image.HeadHash,
		Consensus: "weighted-raft", DomainApplied: cloneDomainApplied(image.DomainApplied),
	}
	err = db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket(stateBucket)
		if err != nil {
			return err
		}
		entries, err := tx.CreateBucket(entriesBucket)
		if err != nil {
			return err
		}
		for index, entry := range image.Journal {
			body, err := json.Marshal(entry)
			if err != nil {
				return err
			}
			if err = entries.Put(seqKey(entry.Sequence), body); err != nil {
				return err
			}
			if index%1024 == 1023 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
		}
		if err := putState(tx, status); err != nil {
			return err
		}
		if err := putDeletionFenceTx(tx, image.DeletionFence); err != nil {
			return err
		}
		return putServingDrainsTx(tx, image.ServingDrains)
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		_ = os.Remove(temp)
		return "", err
	}
	installed, err := inspectSnapshotFile(temp)
	if err != nil {
		_ = os.Remove(temp)
		return "", fmt.Errorf("validate installed authority base: %w", err)
	}
	if installed.ClusterID != cfg.ClusterID || installed.NodeID != cfg.NodeID || installed.PeerNodeID != cfg.PeerNodeID ||
		installed.Incarnation != cfg.Incarnation || installed.Epoch != cfg.Epoch || installed.Role != cfg.Role ||
		installed.Last != image.Applied || installed.HeadHash != image.HeadHash ||
		installed.Consensus != "weighted-raft" {
		_ = os.Remove(temp)
		return "", errors.New("installed authority base does not match the snapshot cut")
	}
	return temp, nil
}

func uniqueAuthorityInstallPath(target, purpose string) (string, error) {
	for attempt := 0; attempt < 16; attempt++ {
		var nonce [12]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return "", err
		}
		path := filepath.Join(filepath.Dir(target), "."+filepath.Base(target)+"."+purpose+"-"+hex.EncodeToString(nonce[:]))
		if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
			return path, nil
		} else if err != nil {
			return "", err
		}
	}
	return "", errors.New("could not allocate a unique authority snapshot path")
}

func validateBackupName(target, backup, purpose string) error {
	if backup == "" {
		return nil
	}
	prefix := "." + filepath.Base(target) + "." + purpose + "-"
	if filepath.Dir(backup) != filepath.Dir(target) || !strings.HasPrefix(filepath.Base(backup), prefix) || len(filepath.Base(backup)) != len(prefix)+24 {
		return errors.New("authority snapshot backup path has an unexpected shape")
	}
	return nil
}
