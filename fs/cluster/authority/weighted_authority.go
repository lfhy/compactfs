package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raft"
)

// authorityRaft owns the consensus runtime. The authority owns the application
// journal; native databases remain owned by registered domains. The two logs
// have different indexes: Raft noops never consume an application sequence.
type authorityRaft struct {
	// groupID is the immutable actual Raft configuration identity, which may
	// differ from the product Authority cluster ID. Never infer it from peers.
	groupID    string
	engine     *raft.Node
	activeTerm atomic.Uint64
	activation atomic.Uint64
	cancel     context.CancelFunc
	done       chan struct{}
	once       sync.Once
}

func (r *authorityRaft) decorate(s *Status) {
	r.decorateStatus(s, r.engine.Status())
}

func (r *authorityRaft) decorateStatus(s *Status, v raft.Status) {
	s.Role = Follower
	s.Term, s.LeaderID = v.Term, v.LeaderID
	s.VotingReady = v.VotingReady
	s.Activation = r.activation.Load()
	// A durable commit and its native Apply briefly have different watermarks.
	// Admission waits for the proposal gate/barrier; that normal transition must
	// not retire the runtime and cancel the client which is committing it.
	s.Ready = v.Ready && v.Error == ""
	if v.Role == "leader" {
		s.Role = Leader
	}
	s.Active = s.Ready && s.Role == Leader && r.activeTerm.Load() == v.Term
}

func (a *Authority) weightedRaftConfig(cfg raft.Config) raft.Config {
	if cfg.Directory == "" {
		cfg.Directory = filepath.Join(a.cfg.Directory, "raft")
	}
	cfg.Apply = a.applyWeighted
	cfg.ApplyBatch = a.applyWeightedBatch
	cfg = addWeightedAuthorityCapabilities(cfg)
	if cfg.RestoreSnapshot == nil {
		cfg.RestoreSnapshot = a.RestoreLocalSnapshot
	}
	if cfg.MaxSnapshotBytes == 0 {
		cfg.MaxSnapshotBytes = int(MaxSnapshotBytes)
	}
	return cfg
}

// StartWeightedRaft starts durable replay and automatic election only after all
// native domains have registered. Each new leader term must pass a fresh quorum
// barrier and the admission hook before becoming visible to clients. The hook
// may Bootstrap a previously empty Auth domain. It must honor cancellation.
func (a *Authority) StartWeightedRaft(ctx context.Context, cfg raft.Config, activate func(context.Context, Status) error) error {
	if !a.cfg.Weighted || activate == nil {
		return errors.New("weighted authority and activation callback required")
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	a.mu.RLock()
	existing := a.raft
	a.mu.RUnlock()
	if existing != nil {
		return errors.New("weighted Raft already started")
	}
	if err := a.db.View(checkRestoreComplete); err != nil {
		return err
	}
	if cfg.NodeID != a.cfg.NodeID {
		return errors.New("Raft and authority node identities differ")
	}
	cfg = a.weightedRaftConfig(cfg)
	engine, err := raft.Open(cfg)
	if err != nil {
		return authorityRaftError(err)
	}
	life, cancel := context.WithCancel(ctx)
	r := &authorityRaft{groupID: cfg.ClusterID, engine: engine, cancel: cancel, done: make(chan struct{})}
	a.mu.Lock()
	a.raft = r
	a.mu.Unlock()
	if err = engine.Start(life); err != nil {
		cancel()
		_ = engine.Close()
		a.mu.Lock()
		a.raft = nil
		a.mu.Unlock()
		return authorityRaftError(err)
	}
	// An erased authority/WAL may coexist with intact, ahead native stores.
	// It must stay a nonvoter while replaying the certified surviving prefix;
	// rejecting the initial mismatch here would prevent that safe catch-up.
	// Intact voters still require the ordinary strict startup validation.
	if engine.Status().VotingReady {
		a.raftApplyMu.Lock()
		err = a.validateWatermarks(life)
		a.raftApplyMu.Unlock()
	}
	if err != nil {
		cancel()
		_ = engine.Close()
		a.mu.Lock()
		a.raft = nil
		a.mu.Unlock()
		return authorityRaftError(err)
	}
	go func() {
		defer close(r.done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			v := engine.Status()
			if !a.migrationFenced() && !a.migrationFencePending.Load() && v.Role == "leader" && v.Ready && v.Error == "" && r.activeTerm.Load() != v.Term {
				attempt, stop := context.WithTimeout(life, a.cfg.ReplicationTimeout)
				err := engine.ReadBarrier(attempt)
				if err == nil {
					a.raftApplyMu.Lock()
					err = a.validateWatermarks(attempt)
					a.raftApplyMu.Unlock()
				}
				if err == nil && !a.migrationFenced() && !a.migrationFencePending.Load() {
					err = activate(attempt, a.Status())
				}
				if err == nil && !a.migrationFenced() && !a.migrationFencePending.Load() {
					err = engine.ReadBarrier(attempt)
				}
				if err == nil {
					now := engine.Status()
					if !a.migrationFenced() && !a.migrationFencePending.Load() && now.Role == "leader" && now.Term == v.Term {
						r.activation.Add(1)
						r.activeTerm.Store(v.Term)
					}
				}
				stop()
			}
			select {
			case <-life.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return nil
}

// PendingWeightedSnapshot opens and validates the durable Raft state without
// starting elections, restoring native state or applying the committed tail.
// Startup uses it to install opaque Authority domains into fresh final paths
// before those handles are opened. The returned payload is caller-owned. A nil
// snapshot means the retained WAL has no pending applied checkpoint. Calling
// this method does not reserve the runtime: StartWeightedRaft must still be
// called exactly once after every domain and participant is registered.
func (a *Authority) PendingWeightedSnapshot(ctx context.Context, cfg raft.Config) (*raft.Snapshot, error) {
	if !a.cfg.Weighted {
		return nil, errors.New("pending weighted snapshot requires weighted Raft")
	}
	if err := a.acquire(ctx); err != nil {
		return nil, err
	}
	defer a.release()
	a.mu.RLock()
	started, closed := a.raft != nil, a.closed
	a.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	if started {
		return nil, errors.New("weighted Raft already started")
	}
	if cfg.NodeID != a.cfg.NodeID {
		return nil, errors.New("Raft and authority node identities differ")
	}
	return raft.InspectPendingSnapshot(a.weightedRaftConfig(cfg))
}

func (a *Authority) weightedRuntime() (*authorityRaft, error) {
	a.mu.RLock()
	r, closed := a.raft, a.closed
	a.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	if r == nil {
		return nil, ErrNotReady
	}
	return r, nil
}

// RaftStatus describes consensus progress for discovery and diagnostics; it is
// never a read or write admission proof. Check supplies a fresh quorum barrier.
func (a *Authority) RaftStatus() raft.Status {
	if a.cfg.Hashicorp != nil {
		a.mu.RLock()
		h, closed := a.hashicorp, a.closed
		a.mu.RUnlock()
		if h == nil || closed {
			return raft.Status{}
		}
		// Diagnostics must retain a poison/failure reason even though admission
		// through hashicorpRuntime intentionally fails closed on that state.
		return h.engineStatus()
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return raft.Status{}
	}
	return r.engine.Status()
}

// LeaderBarrier admits only consensus-internal leader work, such as initial
// node registration before storage activation. Client work must use Check.
func (a *Authority) LeaderBarrier(ctx context.Context) error {
	if a.cfg.Hashicorp != nil {
		return a.hashicorpLeaderBarrier(ctx)
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	r, err := a.weightedRuntime()
	if err != nil {
		return err
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	return authorityRaftError(r.engine.ReadBarrier(call))
}

func (a *Authority) weightedView(ctx context.Context, fn func(Status) error) error {
	return a.weightedViewWithNativeQuiesce(ctx, fn, false)
}

// nativeQuiesced is selected only by the source-capture callback while its
// product adapter owns native barriers. It cannot relax any read admission.
func (a *Authority) weightedViewWithNativeQuiesce(ctx context.Context, fn func(Status) error, nativeQuiesced bool) error {
	if fn == nil {
		return errors.New("authority view callback required")
	}
	var err error
	if nativeQuiesced {
		err = a.acquireMigrationQuiesce(ctx)
	} else {
		err = a.acquire(ctx)
	}
	if err != nil {
		return err
	}
	defer a.release()
	fencedRead := false
	if _, ok := a.migrationFenceReadFor(ctx); ok {
		fencedRead = true
	} else if a.migrationFenced() {
		return ErrMigrationFenced
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return err
	}
	admission := a.transactStatus()
	r.decorate(&admission)
	if admission.Role != Leader || (!admission.Active && !fencedRead) {
		return ErrNotLeader
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	if err := r.engine.ReadBarrier(call); err != nil {
		return errors.Join(ErrNotLeader, authorityRaftError(err))
	}
	admission = a.transactStatus()
	r.decorate(&admission)
	if admission.Role != Leader || (!admission.Active && !fencedRead) {
		return ErrNotLeader
	}
	// The local transaction/view belongs to this barrier. Serialize it with FSM
	// replay, including restart/rebuild, to capture one complete applied prefix.
	if err := a.lockMigrationApply(ctx, nativeQuiesced); err != nil {
		return err
	}
	defer a.raftApplyMu.Unlock()
	s := a.Status()
	if !s.Active && !fencedRead {
		return ErrNotLeader
	}
	return fn(s)
}

// Bootstrap is restricted to the first application command of a fresh group.
// It installs a complete deterministic native seed before client admission.
// Existing committed history wins; replaying an old seed is never allowed.
func (a *Authority) Bootstrap(ctx context.Context, domain string, payload []byte) error {
	if a.cfg.Hashicorp != nil {
		_, err := a.hashicorpTransact(ctx, domain, func(context.Context, uint64) ([]byte, error) { return payload, nil }, true)
		return err
	}
	_, err := a.weightedTransact(ctx, domain, func(context.Context, uint64) ([]byte, error) { return payload, nil }, true)
	return err
}

func (a *Authority) weightedTransact(ctx context.Context, domain string, prepare PrepareFunc, bootstrap bool) (Result, error) {
	result, _, err := a.weightedTransactWithPostCommitProof(ctx, domain, prepare, bootstrap, false)
	return result, err
}

func (a *Authority) weightedTransactWithPostCommitProof(ctx context.Context, domain string, prepare PrepareFunc, bootstrap, mint bool) (Result, *PostCommitProof, error) {
	if err := a.acquire(ctx); err != nil {
		return Result{}, nil, err
	}
	defer a.release()
	if a.migrationFenced() {
		return Result{}, nil, ErrMigrationFenced
	}
	r, err := a.weightedRuntime()
	if err != nil {
		return Result{}, nil, err
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	// ProposeInTerm performs the fresh weighted-quorum append and waits for
	// local Apply. The Authority gate serializes this call with prior
	// proposals, while activation already established a complete applied
	// prefix; a second read quorum here only repeats that wait for writes.
	s := a.transactStatus()
	if a.afterTransactStatus != nil {
		a.afterTransactStatus(s)
	}
	v := r.engine.Status()
	r.decorateStatus(&s, v)
	if bootstrap && s.Last > 0 {
		return Result{s.Applied, s.Epoch, s.Incarnation}, nil, nil
	}
	if s.Role != Leader || !s.Ready || !bootstrap && !s.Active {
		return Result{}, nil, ErrNotLeader
	}
	// A cancelled proposal releases this gate while its committed FSM can
	// still publish a newer journal cut. Bootstrap also prepares from that
	// cut, even before activation. Reject before resource-owning prepare;
	// never retry a callback implicitly with a different sequence.
	current := a.transactStatus()
	if current.Last != s.Last || current.Committed != s.Committed || current.Applied != s.Applied ||
		current.HeadHash != s.HeadHash || current.Pending != s.Pending || current.Epoch != s.Epoch ||
		current.Incarnation != s.Incarnation || !bootstrap && (r.activation.Load() != s.Activation || r.activeTerm.Load() != s.Term) {
		return Result{}, nil, ErrNotReady
	}
	// Unlike ordinary writes, Bootstrap can run before the activation barrier
	// has completed. Matching journal scalars alone can hide a committed FSM
	// before RAM publication, or an indeterminate uncommitted Raft tail. These
	// local checks only reject unsafe preparation; the proposal below still
	// requires the actual expected-term quorum and complete local Apply.
	if bootstrap && (s.Pending || s.Last != s.Committed || s.Committed != s.Applied ||
		v.Last != v.Commit || v.Commit != v.Applied || v.LeaderID != a.cfg.NodeID) {
		return Result{}, nil, ErrNotReady
	}
	a.mu.RLock()
	apply := a.domains[domain]
	a.mu.RUnlock()
	if apply == nil || prepare == nil {
		return Result{}, nil, errors.New("registered authority domain and prepare function required")
	}
	payload, err := prepare(call, s.Last+1)
	if err != nil {
		return Result{}, nil, err
	}
	if len(payload) > a.cfg.MaxEntryBytes {
		return Result{}, nil, errors.New("authority payload exceeds limit")
	}
	e := Entry{Sequence: s.Last + 1, Epoch: s.Epoch, Incarnation: s.Incarnation, Domain: domain, Payload: append([]byte(nil), payload...), Previous: s.HeadHash}
	e.Hash = entryHash(e)
	data, err := encodeLegacyCommand(e)
	if err != nil {
		return Result{}, nil, err
	}
	a.proposalCalls.Add(1)
	a.proposalEntries.Add(1)
	proof, err := r.engine.ProposeInTermProof(call, s.Term, data)
	if err != nil {
		proposalErr := authorityRaftError(err)
		// A zero index has exposed no command. Preserve any indeterminate
		// cause carried by an earlier fatal error, rather than weakening it.
		if proof.Index == 0 && !errors.Is(proposalErr, ErrIndeterminate) {
			return Result{}, nil, proposalErr
		}
		r.activeTerm.Store(0)
		return Result{}, nil, errors.Join(ErrIndeterminate, proposalErr)
	}
	if !bootstrap {
		// The proposal proof is captured while the Raft proposal gate and state
		// mutex are held after local Apply. This preserves the old leader/term/
		// ready check without taking a second full Status snapshot.
		if proof.Role != "leader" || !proof.Ready || proof.Term != s.Term || r.activeTerm.Load() != proof.Term {
			return Result{}, nil, ErrIndeterminate
		}
	}
	var postCommit *PostCommitProof
	if mint && !bootstrap {
		postCommit = a.newPostCommitProof(ctx, r, e, proof)
	}
	return Result{e.Sequence, s.Epoch, s.Incarnation}, postCommit, nil
}

func (a *Authority) applyWeighted(ctx context.Context, index, term uint64, payload []byte) error {
	if command, recognized, err := decodeMigrationFenceCommand(payload); recognized {
		if err != nil {
			return err
		}
		a.raftApplyMu.Lock()
		defer a.raftApplyMu.Unlock()
		return a.applyMigrationFenceCommand(ctx, command, migrationFenceControlMetadata{Index: index, Term: term, PayloadSHA256: migrationFencePayloadDigest(payload)}, nil)
	}
	e, err := a.decodeWeightedEntry(payload)
	if err != nil {
		return err
	}
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	return a.applyWeightedEntryLocked(ctx, e)
}

func (a *Authority) decodeWeightedEntry(payload []byte) (Entry, error) {
	e, err := DecodeCommand(payload, a.cfg.MaxEntryBytes)
	if err != nil {
		return Entry{}, err
	}
	if (e.Decision != "" && e.Decision != "abort") || e.Epoch == 0 || e.Epoch > a.cfg.Epoch || e.Incarnation == "" || (e.Epoch == a.cfg.Epoch && e.Incarnation != a.cfg.Incarnation) || e.Hash != entryHash(e) || len(e.Payload) > a.cfg.MaxEntryBytes {
		return Entry{}, ErrDiverged
	}
	return e, nil
}

// applyWeightedEntryLocked retains the single-entry replay/native path. The
// range adapter uses it for old prefixes, aborts and domains without staging.
func (a *Authority) applyWeightedEntryLocked(ctx context.Context, e Entry) error {
	// An explicitly provisioned disaster-recovery genesis retains the original
	// hash chain, including older generations and aborted application slots.
	decision := e.Decision
	if decision == "" {
		decision = "commit"
	}
	e.Decision = ""
	s := a.journalStatusApply()
	if e.Sequence <= s.Last {
		old, err := a.getEntry(e.Sequence)
		if err != nil {
			return err
		}
		if old.Hash != e.Hash {
			return ErrDiverged
		}
		if old.Decision == decision {
			return a.applyEntryTxWithStatus(ctx, old, nil, s)
		}
	}
	e.Decision = decision
	if handled, err := a.tryApplyWALOnly(ctx, e, nil, s, true); handled {
		return err
	}
	committed, err := a.storeCommittedEntryWithStatusValidated(e, s)
	if err != nil {
		return err
	}
	return a.applyEntryTxWithStatus(ctx, e, nil, committed)
}

func (a *Authority) handleWeightedRPC(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
	r, err := a.weightedRuntime()
	if err != nil {
		return nil, err
	}
	if method != "authority.raft" {
		return nil, cluster.Error(cluster.CodeNotFound, "unknown weighted Raft method")
	}
	allowed := false
	for _, role := range p.Roles {
		allowed = allowed || role == "meta"
	}
	if !allowed {
		return nil, cluster.Error(cluster.CodePermissionDenied, "physical Raft replica identity required")
	}
	var req raft.Request
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, cluster.Error(cluster.CodeInvalidArgument, "invalid Raft request")
	}
	resp, err := r.engine.Handle(ctx, p.ID, req)
	if err != nil {
		return nil, fmt.Errorf("weighted Raft exchange: %w", authorityRaftError(err))
	}
	return resp, nil
}

func (a *Authority) stopWeighted() {
	a.mu.RLock()
	r := a.raft
	a.mu.RUnlock()
	if r == nil {
		return
	}
	r.once.Do(func() { r.cancel(); _ = r.engine.Close(); <-r.done })
}

// authorityRaftError preserves consensus error details while exposing the
// Authority error contract at the application boundary. The protocol core
// remains independent of service errors and native state-machine types.
func authorityRaftError(err error) error {
	if err == nil {
		return nil
	}
	mapped := []error{err}
	for _, pair := range [][2]error{
		{raft.ErrNotLeader, ErrNotLeader},
		{raft.ErrNotReady, ErrNotReady},
		{raft.ErrIndeterminate, ErrIndeterminate},
		{raft.ErrDiverged, ErrDiverged},
		{raft.ErrSequence, ErrSequence},
		{raft.ErrClosed, ErrClosed},
	} {
		if errors.Is(err, pair[0]) {
			mapped = append(mapped, pair[1])
		}
	}
	if len(mapped) == 1 {
		return err
	}
	return errors.Join(mapped...)
}
