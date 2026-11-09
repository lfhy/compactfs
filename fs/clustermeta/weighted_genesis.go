package clustermeta

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

// InitializeWeightedRaftFromAuthority provisions an offline NEW group from a
// complete, stable application journal. It preserves all committed and aborted
// application sequence/hash links. All original voters must already be stopped
// and isolated; this is disaster recovery, not an online membership change.
// No Apply or transport callback is run. The finished hard state is published
// without replacement only after every command and the final commit are durable.
func InitializeWeightedRaftFromAuthority(cfg WeightedRaftConfig, source io.Reader) (result error) {
	if cfg.Directory == "" {
		return errors.New("weighted raft directory required")
	}
	stage, err := os.MkdirTemp("", ".compactfs-weighted-genesis-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	journal := filepath.Join(stage, "source.db")
	if err = copySnapshot(source, journal); err != nil {
		return err
	}
	status, err := inspectSnapshotFile(journal)
	if err != nil {
		return err
	}
	if status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return ErrIndeterminate
	}
	sourceDB, err := bolt.Open(journal, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer sourceDB.Close()
	destination := cfg.Directory
	cfg.Directory = filepath.Join(stage, "raft")
	if err = InitializeWeightedRaft(cfg); err != nil {
		return err
	}
	cfg.Bootstrap = false
	cfg.Apply = func(context.Context, uint64, uint64, []byte) error { return nil }
	if cfg.Call == nil {
		cfg.Call = func(context.Context, string, WeightedRaftRequest) (WeightedRaftResponse, error) {
			return WeightedRaftResponse{}, ErrNotReady
		}
	}
	r, err := OpenWeightedRaft(cfg)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			result = errors.Join(result, r.Close())
		}
	}()
	r.state.Term = 1
	batch := make([]WeightedRaftEntry, 0, r.cfg.MaxBatchEntries)
	batchBytes := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := r.persistLocked(batch, 0); err != nil {
			return err
		}
		batch, batchBytes = batch[:0], 0
		return nil
	}
	err = sourceDB.View(func(tx *bolt.Tx) error {
		return tx.Bucket(entriesBucket).ForEach(func(_, value []byte) error {
			var entry Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return err
			}
			switch entry.Decision {
			case "commit":
				entry.Decision = ""
			case "abort":
			default:
				return ErrIndeterminate
			}
			data, err := json.Marshal(entry)
			if err != nil {
				return err
			}
			command := WeightedRaftEntry{Index: entry.Sequence, Term: 1, Kind: "command", Data: data}
			command.Checksum = weightedEntryChecksum(command)
			if err = r.validateEntry(command); err != nil {
				return err
			}
			if len(batch) > 0 && (len(batch) >= r.cfg.MaxBatchEntries || len(data) > r.cfg.MaxBatchBytes-batchBytes) {
				if err = flush(); err != nil {
					return err
				}
			}
			batch = append(batch, command)
			batchBytes += len(data)
			return nil
		})
	})
	if err == nil {
		err = flush()
	}
	if err == nil {
		if r.last != status.Last {
			return ErrDiverged
		}
		r.state.Commit = r.last
		err = r.persistLocked(nil, 0)
	}
	if err != nil {
		return err
	}
	err = r.Close()
	closed = true
	if err != nil {
		return err
	}
	if err = os.MkdirAll(destination, 0700); err != nil {
		return err
	}
	// Both paths may be on different filesystems. Copy into a private sibling
	// first, then link the completed file without replacing an existing voter.
	in, err := os.Open(filepath.Join(cfg.Directory, "weighted-raft.db"))
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.CreateTemp(destination, ".weighted-genesis-*")
	if err != nil {
		return err
	}
	temporary := out.Name()
	defer os.Remove(temporary)
	_, copyErr := io.Copy(out, in)
	err = errors.Join(copyErr, out.Sync(), out.Close())
	if err != nil {
		return err
	}
	if err = os.Link(temporary, filepath.Join(destination, "weighted-raft.db")); err != nil {
		return err
	}
	return utils.SyncDir(destination)
}
