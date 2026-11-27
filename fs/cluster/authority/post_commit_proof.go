package authority

import (
	"context"
	"errors"
	"maps"
	"sync/atomic"

	"github.com/lfhy/compactfs/utils/raft"
)

// PostCommitProof permits one immediate follow-up view of the exact cut that
// a successful weighted proposal durably committed and applied. It is neither
// a cached leader lease nor a general admission token. Callers must keep it
// inside the same higher-level operation, never in a session or background job,
// and defer Revoke when that operation finishes. The original context alone
// cannot describe the end of an operation using context.Background(). All
// fields are private; copying this wrapper shares its one use and revocation.
type PostCommitProof struct {
	state *postCommitProofState
}

type postCommitProofState struct {
	consumed  atomic.Bool
	revoked   atomic.Bool
	mintDone  <-chan struct{}
	authority *Authority
	runtime   *authorityRaft
	status    Status
	raft      raft.Status
}

// Revoke prevents a proof that has not yet passed validation under the
// Authority gate and Apply lock from bypassing a fresh read quorum. It is
// idempotent and safe on nil, copied wrappers, and concurrent attempts. It does
// not cancel or wait for a callback that has already passed admission. The trusted caller
// must defer Revoke at its actual operation boundary; this is not automatic RPC
// expiry and never infers a logical lifetime from a background context.
func (p *PostCommitProof) Revoke() {
	if p != nil && p.state != nil {
		p.state.revoked.Store(true)
	}
}

// TransactWithPostCommitProof has Transact's commit/error contract and may
// additionally return a one-use proof for an immediately following view.
// Unsupported engines and a changed cut return nil proof without changing a
// successful transaction into an error. It never weakens proposal quorum,
// local Apply, native durability, or ErrIndeterminate handling.
func (a *Authority) TransactWithPostCommitProof(ctx context.Context, domain string, prepare PrepareFunc) (Result, *PostCommitProof, error) {
	if a.cfg.Weighted {
		return a.weightedTransactWithPostCommitProof(ctx, domain, prepare, false, true)
	}
	result, err := a.Transact(ctx, domain, prepare)
	return result, nil, err
}

// ViewAfterCommit runs fn with the same locking and dynamic admission checks
// as ViewBarrier. Only an unused, unrevoked proof of this exact, still-stable
// weighted runtime cut may avoid another read quorum. Every mismatch uses ViewBarrier
// after releasing the local locks; inactive/fenced/closed runtimes fail closed.
// The callback must retain its actual work, such as native Sync and its errors,
// and must not recursively transact or acquire an Authority view.
func (a *Authority) ViewAfterCommit(ctx context.Context, proof *PostCommitProof, fn func(Status) error) error {
	var p *postCommitProofState
	if proof != nil {
		p = proof.state
	}
	unused := p != nil && p.consumed.CompareAndSwap(false, true)
	if fn == nil {
		return errors.New("authority view callback required")
	}
	if !unused {
		return a.ViewBarrier(ctx, fn)
	}
	if p.authority != a || !a.cfg.Weighted {
		return a.ViewBarrier(ctx, fn)
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	used, err := func() (bool, error) {
		defer a.release()
		return a.viewAfterCommitLocked(ctx, p, fn)
	}()
	if used || err != nil {
		return err
	}
	return a.ViewBarrier(ctx, fn)
}

// The caller owns a.gate. Keeping raftApplyMu through validation and fn is
// essential: follower replay and snapshot restoration do not own a.gate.
func (a *Authority) viewAfterCommitLocked(ctx context.Context, proof *postCommitProofState, fn func(Status) error) (bool, error) {
	if a.migrationFenced() {
		return true, ErrMigrationFenced
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return true, err
	}
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	if err := ctx.Err(); err != nil {
		return true, err
	}
	s, _ := a.snapshotState()
	v := r.engine.Status()
	r.decorateStatus(&s, v)
	if !s.Active {
		return true, ErrNotLeader
	}
	select {
	case <-proof.mintDone:
		return false, nil
	default:
	}
	if proof.revoked.Load() ||
		proof.runtime != r || !stablePostCommitCut(s, v) ||
		!samePostCommitStatus(proof.status, s) || proof.raft != v {
		return false, nil
	}
	return true, fn(s)
}

// The caller still owns the transaction's Authority gate. A proposal proof
// names the exact Raft command, including noops' separate index space; the
// application cut alone cannot prove which consensus work completed.
func (a *Authority) newPostCommitProof(ctx context.Context, r *authorityRaft, entry Entry, proposal raft.ProposalProof) *PostCommitProof {
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	if ctx.Err() != nil || a.migrationFenced() {
		return nil
	}
	s, _ := a.snapshotState()
	v := r.engine.Status()
	r.decorateStatus(&s, v)
	if !stablePostCommitCut(s, v) || s.Term != proposal.Term || proposal.Role != "leader" || !proposal.Ready ||
		proposal.Index != v.Last || proposal.Applied != proposal.Index ||
		s.Last != entry.Sequence || s.HeadHash != entry.Hash || s.Epoch != entry.Epoch ||
		s.Incarnation != entry.Incarnation || s.DomainApplied[entry.Domain] != entry.Sequence {
		return nil
	}
	return &PostCommitProof{state: &postCommitProofState{mintDone: ctx.Done(), authority: a, runtime: r, status: s, raft: v}}
}

func stablePostCommitCut(s Status, v raft.Status) bool {
	return s.Active && s.Ready && s.VotingReady && s.Role == Leader && s.Term != 0 && s.Activation != 0 &&
		!s.Pending && s.Last == s.Committed && s.Committed == s.Applied &&
		v.Role == "leader" && v.Ready && v.VotingReady && v.Error == "" && v.Term == s.Term &&
		v.Last == v.Commit && v.Commit == v.Applied
}

func samePostCommitStatus(a, b Status) bool {
	return a.Version == b.Version && a.ClusterID == b.ClusterID && a.NodeID == b.NodeID &&
		a.PeerNodeID == b.PeerNodeID && a.Incarnation == b.Incarnation && a.Epoch == b.Epoch &&
		a.Role == b.Role && a.Last == b.Last && a.Committed == b.Committed && a.Applied == b.Applied &&
		a.HeadHash == b.HeadHash && a.Ready == b.Ready && a.Active == b.Active && a.Pending == b.Pending &&
		a.FenceID == b.FenceID && a.Consensus == b.Consensus && a.Term == b.Term && a.LeaderID == b.LeaderID &&
		a.Activation == b.Activation && a.VotingReady == b.VotingReady && maps.Equal(a.DomainApplied, b.DomainApplied)
}
