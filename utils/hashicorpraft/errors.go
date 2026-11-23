package hashicorpraft

import (
	"errors"
	"fmt"

	"github.com/hashicorp/raft"
)

var (
	// ErrClosed means the adapter has shut down and is not restartable.
	ErrClosed = errors.New("hashicorpraft: node is closed")

	// ErrNotStarted means Start has not successfully constructed the engine.
	ErrNotStarted = errors.New("hashicorpraft: node is not started")

	// ErrConfiguration means the durable static voter configuration does not
	// match Options.Members.
	ErrConfiguration = errors.New("hashicorpraft: static member configuration mismatch")

	// ErrBootstrapState means the durable bootstrap completion marker and the
	// actual Raft state are inconsistent, or the marker is unreadable. Start
	// fails closed instead of silently creating a new cluster.
	ErrBootstrapState = errors.New("hashicorpraft: inconsistent bootstrap state")

	// ErrFSMPoisoned means a Restore callback failed after it may have
	// modified application state. The FSM and node reject further mutation,
	// snapshots, and restores until the process is replaced.
	ErrFSMPoisoned = errors.New("hashicorpraft: FSM poisoned by failed restore")

	// ErrCommitted means the command was committed to the Raft log and the
	// local FSM Apply callback ran, but that callback reported an error. The
	// log entry cannot be rolled back.
	ErrCommitted = errors.New("hashicorpraft: committed command failed local apply")

	// ErrNotLeader preserves the upstream not-leader classification.
	ErrNotLeader = raft.ErrNotLeader

	// ErrLeadershipLost preserves the upstream indeterminate-write
	// classification.
	ErrLeadershipLost = raft.ErrLeadershipLost

	// ErrEnqueueTimeout preserves the upstream enqueue timeout
	// classification. It only describes work that did not enter the apply
	// queue and does not make a later operation determinate.
	ErrEnqueueTimeout = raft.ErrEnqueueTimeout

	// ErrAbortedByRestore preserves the upstream classification for a command
	// replaced by a snapshot restore.
	ErrAbortedByRestore = raft.ErrAbortedByRestore

	// ErrTermChanged means the caller's expected term did not match. If a
	// proposal was already accepted, the returned error also wraps
	// ErrIndeterminate.
	ErrTermChanged = errors.New("hashicorpraft: leadership term changed")

	// ErrIndeterminate means the command may have committed even though this
	// call returned an error.
	ErrIndeterminate = errors.New("hashicorpraft: proposal outcome is indeterminate")
)

func mapError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, raft.ErrNotLeader):
		return fmt.Errorf("%w: %v", ErrNotLeader, err)
	case errors.Is(err, raft.ErrLeadershipLost):
		return fmt.Errorf("%w: %v", ErrLeadershipLost, err)
	case errors.Is(err, raft.ErrEnqueueTimeout):
		return fmt.Errorf("%w: %v", ErrEnqueueTimeout, err)
	case errors.Is(err, raft.ErrRaftShutdown):
		return fmt.Errorf("%w: %v", ErrClosed, err)
	case errors.Is(err, raft.ErrAbortedByRestore):
		return fmt.Errorf("%w: %v", ErrAbortedByRestore, err)
	default:
		return err
	}
}
