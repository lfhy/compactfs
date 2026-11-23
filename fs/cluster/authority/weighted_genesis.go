package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// InitializeWeightedRaftFromAuthority provisions an offline NEW group from a
// complete, stable application journal. It preserves all committed and aborted
// application sequence/hash links. All original voters must already be stopped
// and isolated; this is disaster recovery, not an online membership change.
// No Apply or transport callback is run. The finished hard state is published
// without replacement only after every command and the final commit are durable.
func InitializeWeightedRaftFromAuthority(cfg raft.Config, source io.Reader) error {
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
	if status.Consensus != string(EngineWeightedRaft) {
		return fmt.Errorf("%w: weighted genesis requires a weighted-raft source, got %q",
			ErrEngineConflict, status.Consensus)
	}
	if status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return ErrIndeterminate
	}
	sourceDB, err := bolt.Open(journal, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer sourceDB.Close()
	return authorityRaftError(raft.InitializeFromCommands(context.Background(), cfg, func(yield func([]byte) error) error {
		var count uint64
		err := sourceDB.View(func(tx *bolt.Tx) error {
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
				count++
				if entry.Sequence != count {
					return ErrSequence
				}
				data, err := json.Marshal(entry)
				if err != nil {
					return err
				}
				return yield(data)
			})
		})
		if err == nil && count != status.Last {
			err = ErrDiverged
		}
		return err
	}))
}
