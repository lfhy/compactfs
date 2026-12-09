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
	rangeCut  *postCommitRangeCut
}

// postCommitRangeCut names the exact ordered Authority batch whose successful
// local Apply and native Sync preceded this proof. A scalar proof has no range
// cut and therefore cannot authorize a batch sync elision.
type postCommitRangeCut struct {
	FirstSequence  uint64
	LastSequence   uint64
	FirstRaftIndex uint64
	LastRaftIndex  uint64
	TailDomain     string
	TailHash       string
	// DomainSequences records the last exact application sequence of each
	// domain in this ordered range. The range tail hash still binds the whole
	// command sequence; this map only lets a native engine confirm that its
	// own domain was part of that exact range when a later WAL-only suffix
	// (for example a fused writerlease release) owns the tail.
	DomainSequences map[string]uint64
}

// RangeTail reports the exact application-domain tail of a batch proof. Scalar
// proofs return false.
func (p *PostCommitProof) RangeTail() (domain string, sequence uint64, ok bool) {
	if p == nil || p.state == nil || p.state.rangeCut == nil {
		return "", 0, false
	}
	cut := p.state.rangeCut
	return cut.TailDomain, cut.LastSequence, true
}

// RangeDomainSequence reports the last exact sequence of domain in the batch
// proof's ordered range. It returns false for scalar proofs, an empty domain,
// or a domain absent from the range. The returned sequence is only an identity;
// ConfirmPostCommitRange still consumes and validates the whole proof.
func (p *PostCommitProof) RangeDomainSequence(domain string) (uint64, bool) {
	if p == nil || p.state == nil || p.state.rangeCut == nil || domain == "" {
		return 0, false
	}
	sequence, ok := p.state.rangeCut.DomainSequences[domain]
	return sequence, ok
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
	used, err := a.TryViewAfterCommit(ctx, proof, fn)
	if used || err != nil {
		return err
	}
	return a.ViewBarrier(ctx, fn)
}

// TryViewAfterCommit is the no-fallback form of ViewAfterCommit. A true result
// means fn ran under the same Authority gate and raftApplyMu after validating
// the exact proof cut. False,nil means the proof was absent, already consumed,
// foreign, revoked or stale; the caller must perform its full fresh-read and
// native-durability path. Errors remain closed failures and must not fall back.
func (a *Authority) TryViewAfterCommit(ctx context.Context, proof *PostCommitProof, fn func(Status) error) (bool, error) {
	var p *postCommitProofState
	if proof != nil {
		p = proof.state
	}
	unused := p != nil && p.consumed.CompareAndSwap(false, true)
	if fn == nil {
		return false, errors.New("authority view callback required")
	}
	if !unused {
		return false, nil
	}
	if p.authority != a || !a.cfg.Weighted {
		return false, nil
	}
	if err := a.acquire(ctx); err != nil {
		return true, err
	}
	defer a.release()
	return a.viewAfterCommitLocked(ctx, p, fn)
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
		!samePostCommitStatus(proof.status, s) || proof.raft != v ||
		!postCommitRangeMatches(s, v, proof.rangeCut) {
		return false, nil
	}
	return true, fn(s)
}

func postCommitRangeMatches(s Status, v raft.Status, cut *postCommitRangeCut) bool {
	if cut == nil {
		return true
	}
	if cut.FirstSequence == 0 || cut.FirstSequence > cut.LastSequence ||
		cut.FirstRaftIndex == 0 || cut.FirstRaftIndex > cut.LastRaftIndex ||
		cut.TailDomain == "" || cut.TailHash == "" || len(cut.DomainSequences) == 0 ||
		s.Last != cut.LastSequence || s.HeadHash != cut.TailHash ||
		s.DomainApplied[cut.TailDomain] != cut.LastSequence || v.Last != cut.LastRaftIndex {
		return false
	}
	for domain, sequence := range cut.DomainSequences {
		if domain == "" || sequence < cut.FirstSequence || sequence > cut.LastSequence ||
			s.DomainApplied[domain] != sequence {
			return false
		}
	}
	return true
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

// newBatchPostCommitProof is called under the Authority gate after
// ProposeBatchInTerm returned only after the complete local range applied. It
// captures the exact application and Raft range tails; no fresh read quorum or
// additional native Sync is implied. Any later command/replay/activation makes
// TryViewAfterCommit reject it.
func (a *Authority) newBatchPostCommitProof(ctx context.Context, r *authorityRaft, firstSequence, lastSequence, firstIndex, lastIndex uint64, entries []Entry) *PostCommitProof {
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	if ctx.Err() != nil || a.migrationFenced() || len(entries) == 0 ||
		uint64(len(entries)) != lastSequence-firstSequence+1 {
		return nil
	}
	domainSequences := make(map[string]uint64, len(entries))
	for index, entry := range entries {
		if entry.Sequence != firstSequence+uint64(index) || entry.Domain == "" {
			return nil
		}
		domainSequences[entry.Domain] = entry.Sequence
	}
	tail := entries[len(entries)-1]
	if tail.Sequence != lastSequence {
		return nil
	}
	s, _ := a.snapshotState()
	v := r.engine.Status()
	r.decorateStatus(&s, v)
	if !stablePostCommitCut(s, v) || s.Last != lastSequence || s.HeadHash != tail.Hash ||
		s.Epoch != tail.Epoch || s.Incarnation != tail.Incarnation ||
		s.DomainApplied[tail.Domain] != lastSequence || v.Last != lastIndex {
		return nil
	}
	return &PostCommitProof{state: &postCommitProofState{
		mintDone: ctx.Done(), authority: a, runtime: r, status: s, raft: v,
		rangeCut: &postCommitRangeCut{
			FirstSequence: firstSequence, LastSequence: lastSequence,
			FirstRaftIndex: firstIndex, LastRaftIndex: lastIndex,
			TailDomain: tail.Domain, TailHash: tail.Hash, DomainSequences: domainSequences,
		},
	}}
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
