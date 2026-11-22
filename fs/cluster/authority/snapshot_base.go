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
	header, domains, journal, err := inspectSnapshotForConfig(cfg, snapshot)
	if err != nil {
		return LocalSnapshotInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return LocalSnapshotInfo{}, err
	}
	info := LocalSnapshotInfo{
		Generation: header.RaftGeneration, LastIncludedIndex: header.LastIncludedIndex,
		LastIncludedTerm: header.LastIncludedTerm, Commit: header.RaftCommit, Applied: header.RaftApplied,
		Authority: header.Authority, Journal: make([]Entry, len(journal)), Domains: make([]SnapshotDomain, len(domains)),
	}
	for index, entry := range journal {
		entry.Payload = append([]byte(nil), entry.Payload...)
		info.Journal[index] = entry
	}
	for index, domain := range domains {
		domain.Payload = append([]byte(nil), domain.Payload...)
		info.Domains[index] = domain
	}
	return info, nil
}

func inspectSnapshotForConfig(cfg Config, snapshot raft.Snapshot) (localSnapshotHeader, []SnapshotDomain, []Entry, error) {
	var header localSnapshotHeader
	if !cfg.Weighted || cfg.ClusterID == "" || cfg.NodeID == "" || cfg.PeerNodeID == "" || cfg.NodeID == cfg.PeerNodeID ||
		cfg.Incarnation == "" || cfg.Epoch == 0 || (cfg.Role != Leader && cfg.Role != Follower) {
		return header, nil, nil, errors.New("snapshot base install requires a complete weighted authority identity")
	}
	header, domains, journal, err := decodeLocalSnapshot(snapshot.Payload)
	if err != nil {
		return header, nil, nil, err
	}
	if header.Version != localSnapshotVersion {
		return header, nil, nil, errors.New("snapshot base install requires a CPFSAUS1 v2 journal")
	}
	if header.ClusterID != cfg.ClusterID || header.PeerNodeID != cfg.PeerNodeID ||
		header.Incarnation != cfg.Incarnation || header.Epoch != cfg.Epoch || header.Consensus != "weighted-raft" ||
		header.NodeID == "" || header.NodeID == header.PeerNodeID ||
		header.RaftGeneration != snapshot.Generation || header.LastIncludedIndex != snapshot.LastIncludedIndex ||
		header.LastIncludedTerm != snapshot.LastIncludedTerm || header.RaftCommit != snapshot.Commit ||
		header.RaftApplied != snapshot.Applied || snapshot.Generation == 0 || snapshot.LastIncludedIndex == 0 ||
		snapshot.LastIncludedTerm == 0 || snapshot.Applied != snapshot.LastIncludedIndex || snapshot.Commit < snapshot.Applied {
		return header, nil, nil, errors.New("snapshot base identity or Raft prefix mismatch")
	}
	source := header.Authority
	if source.Version != Version || source.ClusterID != cfg.ClusterID || source.NodeID != header.NodeID ||
		source.PeerNodeID != cfg.PeerNodeID || source.Incarnation != cfg.Incarnation || source.Epoch != cfg.Epoch ||
		source.Consensus != "weighted-raft" || source.Role != Follower ||
		source.Last != source.Committed || source.Applied != source.Committed || source.Last != uint64(len(journal)) ||
		source.Pending || source.Ready || source.Active || source.Term != 0 || source.LeaderID != "" ||
		source.Activation != 0 || source.VotingReady || source.FenceID != "" {
		return header, nil, nil, errors.New("invalid source Authority snapshot state")
	}
	domainsByName := make(map[string]struct{}, len(domains))
	for _, domain := range domains {
		if domain.Version != SnapshotDomainVersion || domain.Domain == "" || domain.Applied != source.DomainApplied[domain.Domain] {
			return header, nil, nil, errors.New("source domain image differs from its applied watermark")
		}
		domainsByName[domain.Domain] = struct{}{}
	}
	for domain := range source.DomainApplied {
		if _, exists := domainsByName[domain]; !exists {
			return header, nil, nil, errors.New("source Authority watermarks differ from its domain images")
		}
	}
	if err := validateSnapshotJournal(header, journal); err != nil {
		return header, nil, nil, err
	}
	return header, domains, journal, nil
}

// InstallSnapshotBase reconstructs this inactive Authority's application
// journal from a v2 CPFSAUS1 snapshot and opens a fresh v2 database only after
// complete identity, hash-chain and source-status validation. A previous
// database is retained as a unique hard-link backup and is never overwritten.
// The visible target is replaced by one atomic rename, so a crash cannot leave
// the authority pathname absent. It cannot run while Raft or a native domain is
// registered.
func InstallSnapshotBase(ctx context.Context, cfg Config, snapshot raft.Snapshot) (backup string, err error) {
	header, _, journal, err := inspectSnapshotForConfig(cfg, snapshot)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := utils.MkdirAll(cfg.Directory, 0700); err != nil {
		return "", err
	}
	target := filepath.Join(cfg.Directory, filename)
	existing, exists, err := inspectExistingAuthorityBase(target, cfg)
	if err != nil {
		return "", err
	}
	if exists {
		targetCut := header.Authority.Applied
		if existing.Committed > targetCut {
			return "", fmt.Errorf("local authority committed prefix %d is ahead of snapshot base %d", existing.Committed, targetCut)
		}
		if err := verifyExistingAuthorityPrefix(ctx, target, existing, journal, targetCut); err != nil {
			return "", err
		}
		if existing.Last == targetCut && existing.Committed == targetCut && existing.Applied == targetCut {
			// A previous rename can have reached the exact cut before its
			// directory fsync failed or the process exited. Retry the directory
			// barrier before declaring this installation durable.
			return "", utils.SyncDir(cfg.Directory)
		}
	}

	temp, err := prepareSnapshotBaseDatabase(ctx, cfg, header, journal)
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

func prepareSnapshotBaseDatabase(ctx context.Context, cfg Config, header localSnapshotHeader, journal []Entry) (string, error) {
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
	status := header.Authority
	status.ClusterID, status.NodeID, status.PeerNodeID = cfg.ClusterID, cfg.NodeID, cfg.PeerNodeID
	status.Incarnation, status.Epoch, status.Role = cfg.Incarnation, cfg.Epoch, cfg.Role
	status.Ready, status.Active, status.Pending = false, false, false
	status.FenceID, status.LeaderID = "", ""
	status.Term, status.Activation, status.VotingReady = 0, 0, false
	status.DomainApplied = make(map[string]uint64, len(header.Authority.DomainApplied))
	for domain, sequence := range header.Authority.DomainApplied {
		status.DomainApplied[domain] = sequence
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
		for index, entry := range journal {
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
		return putState(tx, status)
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
		installed.Last != header.Authority.Applied || installed.HeadHash != header.Authority.HeadHash ||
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
