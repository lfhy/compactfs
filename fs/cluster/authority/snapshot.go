package authority

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

const MaxSnapshotBytes int64 = 1 << 30

type RestoreOptions struct {
	NodeID, PeerNodeID, Incarnation string
	Epoch                           uint64
	Role                            Role
	// Engine and EngineVersion optionally assert the source journal's engine.
	// When empty, the exact persisted status selects the engine; an explicit
	// value must agree rather than changing it during restore.
	Engine        EngineID
	EngineVersion uint32
	// AppendRecords reserves this fresh, inactive leader for one deterministic
	// offline restore batch. Recover remains closed until the batch is sealed.
	AppendRecords bool
}

func restoredConsensusEngine(opts RestoreOptions, status Status) (consensusEngine, error) {
	source, err := consensusEngineFromStatus(status)
	if err != nil {
		return consensusEngine{}, err
	}
	if opts.Engine == "" {
		if opts.EngineVersion != 0 {
			return consensusEngine{}, fmt.Errorf("%w: restore engine version requires an engine id", ErrEngineIdentity)
		}
		return source, nil
	}
	if opts.EngineVersion != EngineVersionV1 {
		return consensusEngine{}, fmt.Errorf("%w: unsupported restore engine version %d", ErrEngineIdentity, opts.EngineVersion)
	}
	var requested consensusEngine
	switch opts.Engine {
	case EngineWeightedRaft:
		requested = weightedConsensusEngine
	case EnginePairedAuthority:
		requested = pairedConsensusEngine
	case EngineHashiCorpRaft:
		requested = hashicorpConsensusEngine
	default:
		return consensusEngine{}, fmt.Errorf("%w: unsupported restore engine %q", ErrEngineIdentity, opts.Engine)
	}
	if requested != source {
		return consensusEngine{}, fmt.Errorf("%w: restore source engine is %s/v%d, requested %s/v%d",
			ErrEngineConflict, source.ID, source.Version, requested.ID, requested.Version)
	}
	return source, nil
}

// Export writes the complete journal and header. The caller must hold an
// existing ViewBarrier or stop all authority operations; Export never acquires
// the gate recursively and does not release the caller's snapshot barrier.
func (a *Authority) Export(w io.Writer) error {
	if w == nil {
		return errors.New("authority snapshot writer required")
	}
	return a.db.View(func(tx *bolt.Tx) error {
		_, err := tx.WriteTo(w)
		return err
	})
}

func copySnapshot(r io.Reader, filename string) error {
	if r == nil {
		return errors.New("authority snapshot reader required")
	}
	f, err := os.OpenFile(filename, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	n, err := io.Copy(f, io.LimitReader(r, MaxSnapshotBytes+1))
	if err == nil && (n < 1 || n > MaxSnapshotBytes) {
		err = errors.New("authority snapshot is empty or exceeds size limit")
	}
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

func inspectSnapshotFile(filename string) (status Status, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("corrupt authority snapshot: %v", value)
		}
	}()
	db, err := bolt.Open(filename, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return status, err
	}
	defer db.Close()
	err = db.View(func(tx *bolt.Tx) error {
		var invalid error
		for checkErr := range tx.Check() {
			if invalid == nil {
				invalid = checkErr
			}
		}
		if invalid != nil {
			return invalid
		}
		state := tx.Bucket(stateBucket)
		if state == nil || tx.Bucket(entriesBucket) == nil {
			return errors.New("authority snapshot has no journal schema")
		}
		return json.Unmarshal(state.Get(stateKey), &status)
	})
	if err != nil {
		return status, err
	}
	if status.Version != Version || status.ClusterID == "" || status.NodeID == "" || status.PeerNodeID == "" || status.NodeID == status.PeerNodeID || status.Incarnation == "" || status.Epoch == 0 || status.Role != Leader && status.Role != Follower {
		return status, errors.New("invalid or unsupported authority snapshot identity")
	}
	if err := db.View(func(tx *bolt.Tx) error { return checkRestoreComplete(tx) }); err != nil {
		return status, err
	}
	a := &Authority{db: db, state: status, cfg: Config{MaxEntryBytes: 64 << 20}}
	if err := a.validateJournal(); err != nil {
		return status, err
	}
	watermarks := make(map[string]uint64)
	err = db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(entriesBucket).ForEach(func(_, value []byte) error {
			var entry Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return err
			}
			if entry.Epoch == 0 || entry.Epoch > status.Epoch || entry.Incarnation == "" || entry.Domain == "" {
				return errors.New("invalid authority snapshot entry identity")
			}
			if entry.Sequence <= status.Applied && entry.Decision == "commit" {
				watermarks[entry.Domain] = entry.Sequence
			}
			return nil
		})
	})
	if err != nil {
		return status, err
	}
	if len(watermarks) != len(status.DomainApplied) {
		return status, errors.New("authority snapshot domain watermarks differ from journal")
	}
	for domain, seq := range watermarks {
		if status.DomainApplied[domain] != seq {
			return status, errors.New("authority snapshot domain watermarks differ from journal")
		}
	}
	return status, nil
}

// InspectRecord validates native pages, the complete hash chain and per-domain
// watermarks without changing the input or opening a live authority writer.
func InspectRecord(r io.Reader) (Status, error) {
	dir, err := os.MkdirTemp("", ".compactfs-authority-inspect-")
	if err != nil {
		return Status{}, err
	}
	defer os.RemoveAll(dir)
	file := filepath.Join(dir, filename)
	if err := copySnapshot(r, file); err != nil {
		return Status{}, err
	}
	return inspectSnapshotFile(file)
}

// RestoreRecord installs a stable offline journal with a new admission
// incarnation and strictly greater epoch. It retains history/sequence but
// requires Recover, Data gate acknowledgements and Activate before serving.
func RestoreRecord(r io.Reader, directory string, opts RestoreOptions) (result Status, err error) {
	if directory == "" || opts.NodeID == "" || opts.PeerNodeID == "" || opts.NodeID == opts.PeerNodeID || opts.Incarnation == "" || opts.Epoch == 0 || opts.Role != Leader && opts.Role != Follower || opts.AppendRecords && opts.Role != Leader {
		return result, errors.New("fresh authority directory and complete restore identity required")
	}
	if err := os.Mkdir(directory, 0700); err != nil {
		return result, err
	}
	complete := false
	defer func() {
		if !complete {
			_ = os.RemoveAll(directory)
		}
	}()
	tmp := filepath.Join(directory, ".restoring.db")
	if err := copySnapshot(r, tmp); err != nil {
		return result, err
	}
	status, err := inspectSnapshotFile(tmp)
	if err != nil {
		return result, err
	}
	if status.Pending || status.Last != status.Committed || status.Applied != status.Committed {
		return result, ErrIndeterminate
	}
	if opts.Incarnation == status.Incarnation || opts.Epoch <= status.Epoch {
		return result, errors.New("restore requires a new incarnation and greater epoch")
	}
	engine, err := restoredConsensusEngine(opts, status)
	if err != nil {
		return result, err
	}
	if err := ensureConsensusEngineOwnership(directory, engine, nil); err != nil {
		return result, err
	}
	status.NodeID, status.PeerNodeID, status.Role = opts.NodeID, opts.PeerNodeID, opts.Role
	status.Incarnation, status.Epoch = opts.Incarnation, opts.Epoch
	status.Consensus = consensusStatus(engine)
	status.Ready, status.Active, status.Pending, status.FenceID = false, false, false, ""
	db, err := bolt.Open(tmp, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return result, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		if err := putState(tx, status); err != nil {
			return err
		}
		bucket := tx.Bucket(stateBucket)
		if !opts.AppendRecords {
			return bucket.Delete(restoreBatchKey)
		}
		body, err := json.Marshal(restoreBatchState{Version: 1, Epoch: status.Epoch, Incarnation: status.Incarnation, BaseSequence: status.Applied})
		if err != nil {
			return err
		}
		return bucket.Put(restoreBatchKey, body)
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		return result, err
	}
	// A hard-link publishes the complete file without replacing a competing
	// pathname. The directory belongs exclusively to this restore attempt.
	if err := os.Link(tmp, filepath.Join(directory, filename)); err != nil {
		return result, err
	}
	if err := os.Remove(tmp); err != nil {
		return result, err
	}
	if err := utils.SyncDir(directory); err != nil {
		return result, err
	}
	if err := utils.SyncDir(filepath.Dir(directory)); err != nil {
		return result, err
	}
	complete = true
	return status, nil
}
