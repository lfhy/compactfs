// Package replica adapts native metadata transactions to a shared application
// authority. The authority owns consensus; the adapter owns its native engine.
package replica

import (
	"context"
	"errors"
	"io"
	"sync"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

// Engine records deterministic metadata edits in the common authority log. It
// deliberately does not implement meta.AsyncUpdater: namespace RAM must not
// publish changes before commit and local application are confirmed.
type Engine struct {
	base           meta.Engine
	authority      *clustermeta.Authority
	domain         string
	durableCommit  bool
	snapshotMu     sync.Mutex
	restoreReceipt *namespaceSnapshotReceipt
	once           sync.Once
	closeErr       error
}

// HonorsCommitAdmission marks the strict engine as supporting metadata
// preconditions in the same authority transaction as Write/Apply.
func (*Engine) HonorsCommitAdmission() {}

// NewEngine registers the domain state machine, native watermark and snapshot
// participant. On success it transfers ownership of base; the authority remains
// borrowed. A base without a reachable Syncer is accepted for compatibility,
// but this engine then conservatively withholds DurableReplicatedCommitter
// because it cannot prove the native Apply reached durable storage. A Scope
// view is inspected through to its base instead of being trusted merely because
// it exposes a compatibility Sync method.
func NewEngine(base meta.Engine, authority *clustermeta.Authority, domain string) (*Engine, error) {
	if base == nil || authority == nil || domain == "" {
		return nil, errors.New("base engine, authority and domain required")
	}
	durableCommit := meta.HasDurableSync(base)
	e := &Engine{base: base, authority: authority, domain: domain, durableCommit: durableCommit}
	if err := authority.Register(domain, e.Apply); err != nil {
		return nil, err
	}
	if err := authority.RegisterWatermark(domain, func(ctx context.Context) (uint64, error) { return meta.ReadReplicatedSequence(ctx, base, domain) }); err != nil {
		return nil, err
	}
	if err := authority.RegisterSnapshotParticipant(domain, clustermeta.SnapshotParticipant{
		Capture:                e.captureSnapshot,
		Restore:                e.restoreSnapshot,
		Fresh:                  e.freshSnapshot,
		Verify:                 e.verifySnapshotReplay,
		ClassifyInitialization: e.classifyInitialization,
	}); err != nil {
		return nil, err
	}
	return e, nil
}

// Base returns the borrowed native engine for capture inside an existing
// authority barrier. Direct reads bypass the service gate.
func (e *Engine) Base() meta.Engine { return e.base }
func (e *Engine) View(ctx context.Context, fn func(meta.ReadTx) error) error {
	return e.authority.ViewBarrier(ctx, func(clustermeta.Status) error { return e.base.View(ctx, fn) })
}
func (e *Engine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	scope := e.postCommitUpdate(ctx)
	if fn == nil {
		err := errors.New("nil metadata transaction")
		if scope != nil {
			scope.complete(nil, err)
		}
		return err
	}
	prepare := func(ctx context.Context, _ uint64) ([]byte, error) {
		// Transact runs prepare while holding the common authority gate. Check
		// external ownership here so a revoke cannot interleave between a
		// successful validation and this metadata proposal.
		if check, ok := meta.CommitAdmissionFrom(ctx); ok {
			if err := check(ctx); err != nil {
				return nil, err
			}
		}
		return meta.PrepareReplication(ctx, e.base, fn)
	}
	if scope != nil {
		_, proof, err := e.authority.TransactWithPostCommitProof(ctx, e.domain, prepare)
		scope.complete(proof, err)
		return err
	}
	_, err := e.authority.Transact(ctx, e.domain, prepare)
	return err
}

// PrepareReplication captures the same deterministic native edits as Update
// without taking another Authority barrier. The caller must already own the
// shared Authority gate and must apply the returned command in that same ordered
// range before publishing dependent RAM. Ordinary callers use Update, which
// preserves the public admission and quorum boundary.
func (e *Engine) PrepareReplication(ctx context.Context, fn func(meta.Tx) error) ([]byte, error) {
	return meta.PrepareReplication(ctx, e.base, fn)
}

// DurableReplicatedCommit reports the constructor-proven native durability
// property documented by meta.DurableReplicatedCommitter. Update returns only
// after Authority has synchronously applied the proposal, and ApplyReplication
// completes base.Sync for both new and idempotently replayed sequences. Without
// a Syncer base this remains false so callers keep their own metadata barrier;
// leader/term rejection or any Apply error likewise prevents a successful
// Update from becoming a skip decision.
func (e *Engine) DurableReplicatedCommit() bool { return e.durableCommit }

// Apply persists edits and their native watermark before the authority can
// confirm application. Metadata owns the durable batch format and validation.
func (e *Engine) Apply(ctx context.Context, seq uint64, payload []byte) error {
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	err := meta.ApplyReplication(ctx, e.base, e.domain, seq, payload)
	if errors.Is(err, meta.ErrReplicationSequence) {
		return clustermeta.ErrSequence
	}
	if err != nil {
		return err
	}
	return e.advanceSnapshotReceipt(ctx, seq)
}
func (e *Engine) Barrier(ctx context.Context) error {
	return e.authority.ViewBarrier(ctx, func(clustermeta.Status) error { return nil })
}
func (e *Engine) Sync(ctx context.Context) error {
	sync := func(clustermeta.Status) error {
		if syncer, ok := e.base.(meta.Syncer); ok {
			return syncer.Sync(ctx)
		}
		return nil
	}
	if proof := e.takePostCommitProof(ctx); proof != nil {
		return e.authority.ViewAfterCommit(ctx, proof, sync)
	}
	return e.authority.ViewBarrier(ctx, sync)
}

// ConfirmPostCommitRange recognizes only the exact Authority batch proof whose
// range includes this engine's namespace sequence and already completed its
// native Apply and Sync. A later WAL-only suffix (fused lease release) may own
// the physical range tail, so membership is exact sequence identity rather than
// tail equality. It does
// not substitute for a scalar PostCommitProof or infer eligibility from the
// engine's static durability capability. The Authority consumes the proof once
// and revalidates its runtime/term/activation/cut under the common gate and
// raftApplyMu. Any mismatch returns false so core performs its original fresh
// barrier and native Sync.
func (e *Engine) ConfirmPostCommitRange(ctx context.Context, candidate meta.PostCommitRangeProof, exactSequence uint64) (bool, error) {
	if !e.durableCommit || exactSequence == 0 {
		return false, nil
	}
	proof, ok := candidate.(*clustermeta.PostCommitProof)
	if !ok || proof == nil {
		return false, nil
	}
	sequence, ok := proof.RangeDomainSequence(e.domain)
	if !ok || sequence != exactSequence {
		return false, nil
	}
	return e.authority.TryViewAfterCommit(ctx, proof, func(clustermeta.Status) error { return nil })
}

// Snapshot requires an existing authority barrier. It snapshots base directly
// so coordinated capture cannot recursively acquire the authority gate.
func (e *Engine) Snapshot(ctx context.Context, w io.Writer) error {
	snapshotter, ok := e.base.(meta.Snapshotter)
	if !ok {
		return errors.New("base metadata engine cannot snapshot")
	}
	return snapshotter.Snapshot(ctx, w)
}
func (e *Engine) Close() error {
	e.once.Do(func() { e.closeErr = e.base.Close() })
	return e.closeErr
}

var _ meta.Engine = (*Engine)(nil)
var _ meta.Syncer = (*Engine)(nil)
var _ meta.PostCommitSyncer = (*Engine)(nil)
var _ meta.PostCommitRangeSyncer = (*Engine)(nil)
var _ meta.Barrier = (*Engine)(nil)
var _ meta.DurableReplicatedCommitter = (*Engine)(nil)
