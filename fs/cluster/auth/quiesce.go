package auth

import (
	"context"
	"errors"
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
// Authority fence. The proof says nothing about other Auth members, Meta,
// network isolation, external writers, or power-loss durability.
type QuiesceProof struct {
	Version     uint32 `json:"version"`
	ClusterID   string `json:"cluster_id"`
	NodeID      string `json:"node_id"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
	Sequence    uint64 `json:"sequence"`
}

// Quiesce holds the local mutation admission mutex for the complete callback.
// The caller-owned callback may install a distributed Authority migration
// fence while this lock is held. Existing mutators are allowed to finish
// before the lock is acquired; later mutators cannot enter until the fence
// callback has returned and will encounter the Authority gate again.
func (s *Server) Quiesce(ctx context.Context, fn func() error) error {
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
		if err := s.gate(ctx); err != nil {
			return err
		}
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
