package auth

import (
	"context"
	"errors"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
)

// QuiesceProofVersion identifies the local Auth mutation-barrier proof shape.
// It is intentionally separate from the Authority migration-fence format:
// this package proves only that this Auth process has stopped admitting local
// catalog mutations while the callback runs.
const QuiesceProofVersion = uint32(1)

// ErrQuiesceProofUnavailable means the caller sampled outside the callback
// that owns the Auth mutation barrier, or the barrier is no longer active.
var ErrQuiesceProofUnavailable = errors.New("Auth quiesce proof is unavailable")

// QuiesceProof is a local, callback-scoped Auth observation. AppliedSequence
// is the native state visible before the caller installs its distributed
// Authority fence. Quiesce holds the apply barrier while the callback runs, so
// the sequence cannot advance underneath the proof. The proof says nothing
// about other Auth members, Meta, network isolation, external writers, or
// power-loss durability.
type QuiesceProof struct {
	Version     uint32 `json:"version"`
	ClusterID   string `json:"cluster_id"`
	NodeID      string `json:"node_id"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
	Sequence    uint64 `json:"sequence"`
}

// Quiesce holds the local mutation admission and apply barriers for the
// complete callback. The caller-owned callback may install a distributed
// Authority migration fence while these locks are held. Existing mutators and
// Apply calls are allowed to finish before the barriers are acquired; later
// mutators and Apply calls cannot enter until the fence callback has returned.
func (s *Server) Quiesce(ctx context.Context, fn func() error) error {
	return s.quiesce(ctx, false, fn)
}

// QuiesceForAuthorityMigration holds the same local mutation and apply
// barriers as Quiesce. It tolerates only the ordinary gate's exact
// authority.ErrMigrationFenced sentinel; all other gate errors still refuse
// entry. Only the authenticated Authority migration handler may use this
// path: its callback must enforce the exact source cut, durable fence
// identity, fresh consensus quorum and native watermarks before publishing
// evidence. This does not grant read/write admission or clear a fence.
func (s *Server) QuiesceForAuthorityMigration(ctx context.Context, fn func() error) error {
	return s.quiesce(ctx, true, fn)
}

func (s *Server) quiesce(ctx context.Context, allowAuthorityMigrationFence bool, fn func() error) error {
	if fn == nil {
		return errors.New("Auth quiesce callback required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return errors.New("Auth closed")
	}
	s.mutationMu.Lock()
	defer s.mutationMu.Unlock()
	if s.closed.Load() {
		return errors.New("Auth closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Check the distributed gate after taking the local mutex. mutate releases
	// its Authority gate check before waiting on mutationMu, so this ordering
	// cannot create a gate/mutex cycle.
	if s.gate != nil {
		if err := s.gate(ctx); err != nil && (!allowAuthorityMigrationFence || err != clusterauthority.ErrMigrationFenced) {
			return err
		}
	}
	// Keep the lock order mutationMu -> applyMu, matching Close and mutate's
	// Apply path. Taking applyMu before mutationMu would allow an in-flight
	// mutator to hold mutationMu while waiting for applyMu, deadlocking the
	// quiesce path. Holding applyMu across the callback drains any Apply that
	// was already admitted and keeps the proof sequence stable until the
	// Authority fence callback has returned.
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	s.quiescing.Store(true)
	defer s.quiescing.Store(false)
	return fn()
}

// QuiesceProof returns a proof only while Quiesce's callback is running.
// It deliberately does not call the distributed gate itself; the callback
// must bind this observation to an Authority fence before serving a target.
func (s *Server) QuiesceProof() (QuiesceProof, error) {
	if s.closed.Load() || !s.quiescing.Load() {
		return QuiesceProof{}, ErrQuiesceProofUnavailable
	}
	snapshot := s.snapshot.Load()
	if snapshot == nil {
		return QuiesceProof{}, ErrQuiesceProofUnavailable
	}
	return QuiesceProof{
		Version:     QuiesceProofVersion,
		ClusterID:   s.state.ClusterID,
		NodeID:      NodeID,
		Epoch:       s.state.Epoch,
		Incarnation: s.state.Incarnation,
		Sequence:    snapshot.sequence,
	}, nil
}
