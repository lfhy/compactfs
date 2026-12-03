package auth

import (
	"context"
	"errors"

	"github.com/lfhy/compactfs/fs/cluster"
)

// InitializationCaptureState is a read-only observation of the current native
// Auth snapshot. It supplies no consensus, initialization or serving permission.
type InitializationCaptureState struct {
	ClusterID   string
	Epoch       uint64
	Incarnation string
	Sequence    uint64
}

// ReadInitializationCaptureState reauthenticates the exact RPC caller from the
// current immutable snapshot. The product owner calls it inside Authority's
// verified window, after catch-up; it must not enter Gate, Quiesce or applyMu.
// Physical transport keys are never administrative identities, even if their
// configured roles also contain admin.
func (s *Server) ReadInitializationCaptureState(ctx context.Context, p cluster.Principal) (InitializationCaptureState, error) {
	var zero InitializationCaptureState
	if ctx == nil {
		return zero, errors.New("Auth initialization capture context required")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if s.closed.Load() {
		return zero, cluster.Error(cluster.CodeUnavailable, "Auth closed")
	}
	if _, physical := s.replicaKeys[p.AccessKeyID]; physical {
		return zero, cluster.Error(cluster.CodePermissionDenied, "physical Auth identity is transport-only")
	}
	snapshot := s.snapshot.Load()
	caller, err := s.lookupSnapshot(snapshot, p.AccessKeyID, "")
	if err != nil {
		return zero, err
	}
	if caller.Principal != p.ID || caller.NamespaceID != p.NamespaceID || caller.Revision != p.Revision || !hasRole(caller.Roles, "admin") {
		return zero, cluster.Error(cluster.CodePermissionDenied, "current exact Auth administrator required")
	}
	out := InitializationCaptureState{ClusterID: snapshot.header.Generation.ClusterID, Epoch: snapshot.header.Generation.Epoch,
		Incarnation: snapshot.header.Generation.Incarnation, Sequence: snapshot.sequence}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if s.closed.Load() || s.snapshot.Load() != snapshot {
		return zero, cluster.Error(cluster.CodeUnavailable, "Auth snapshot changed during initialization capture")
	}
	return out, nil
}
