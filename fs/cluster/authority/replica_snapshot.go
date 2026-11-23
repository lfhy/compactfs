package authority

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

// ReplicaRestoreExactGeneration clones a complete, inactive leader checkpoint
// into its fresh follower. The caller must supply the native domain snapshots
// from that same checkpoint and fence the old owner of opts.NodeID. This only
// creates a follower: it never advances a generation or authorizes leadership.
// The complete journal, head and domain watermarks are retained for recovery.
func ReplicaRestoreExactGeneration(r io.Reader, directory string, opts RestoreOptions) (result Status, err error) {
	if directory == "" || opts.NodeID == "" || opts.PeerNodeID == "" || opts.NodeID == opts.PeerNodeID || opts.Epoch == 0 || opts.Incarnation == "" || opts.Role != Follower || opts.AppendRecords {
		return result, errors.New("exact replica restore requires a fresh follower identity")
	}
	if err = os.Mkdir(directory, 0700); err != nil {
		return result, err
	}
	complete := false
	defer func() {
		if !complete {
			_ = os.RemoveAll(directory)
		}
	}()
	temporary := filepath.Join(directory, ".replica-restoring.db")
	if err = copySnapshot(r, temporary); err != nil {
		return result, err
	}
	status, err := inspectSnapshotFile(temporary)
	if err != nil {
		return result, err
	}
	if status.Role != Leader || status.Active || status.Ready || status.Pending || status.Last != status.Committed || status.Applied != status.Committed {
		return result, errors.New("exact replica restore requires a complete inactive leader checkpoint")
	}
	if status.Epoch != opts.Epoch || status.Incarnation != opts.Incarnation || status.NodeID != opts.PeerNodeID || status.PeerNodeID != opts.NodeID {
		return result, ErrDiverged
	}
	engine, err := restoredConsensusEngine(opts, status)
	if err != nil {
		return result, err
	}
	if err := ensureConsensusEngineOwnership(directory, engine, nil); err != nil {
		return result, err
	}
	status.NodeID, status.PeerNodeID, status.Role = opts.NodeID, opts.PeerNodeID, Follower
	status.Consensus = consensusStatus(engine)
	status.Ready, status.Active, status.Pending, status.FenceID = false, false, false, ""
	db, err := bolt.Open(temporary, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return result, err
	}
	err = db.Update(func(tx *bolt.Tx) error { return putState(tx, status) })
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		return result, err
	}
	if err = os.Link(temporary, filepath.Join(directory, filename)); err != nil {
		return result, err
	}
	if err = os.Remove(temporary); err != nil {
		return result, err
	}
	if err = utils.SyncDir(directory); err != nil {
		return result, err
	}
	if err = utils.SyncDir(filepath.Dir(directory)); err != nil {
		return result, err
	}
	complete = true
	return status, nil
}
