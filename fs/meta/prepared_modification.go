package meta

import (
	"context"
	"errors"
	"sync"

	"github.com/lfhy/compactfs/fs/chunk"
)

var (
	// ErrPreparedModificationConsumed rejects reuse of a one-shot namespace
	// range plan. The caller must prepare a fresh plan after any ambiguity.
	ErrPreparedModificationConsumed = errors.New("prepared namespace modification already consumed")
	// ErrPreparedModificationSequence rejects publishing a plan for a different
	// Authority application sequence than the one observed by Apply.
	ErrPreparedModificationSequence = errors.New("prepared namespace modification sequence mismatch")
	// ErrPreparedModificationUnbound rejects Publish before the caller has
	// bound the exact application sequence assigned inside its range plan.
	ErrPreparedModificationUnbound = errors.New("prepared namespace modification sequence is not bound")
)

// ReplicationPreparer captures deterministic namespace bucket edits without
// updating the native engine. Strict replica engines expose this only for a
// caller already holding the shared Authority gate. The returned payload must be
// applied in that same ordered Authority range before Publish is called.
type ReplicationPreparer interface {
	PrepareReplication(context.Context, func(Tx) error) ([]byte, error)
}

// ModificationPreparer reserves the namespace mutation order before any shared
// Authority gate is taken. Ordinary namespace mutations serialize as
// mutationMu then Authority, so a caller that must build its payload from an
// ordered range plan reserves this first and plans inside that range. Holding
// the reservation keeps the validated old inode image stable until the plan is
// published or aborted.
type ModificationPreparer struct {
	namespace *Namespace

	mu   sync.Mutex
	done bool
}

// BeginPreparedModification reserves the process-wide namespace mutation order.
// It performs no I/O and contacts no engine. Call exactly one of Prepare,
// Abort, and (after a successful Prepare) PreparedModification.Publish/Abort.
func (n *Namespace) BeginPreparedModification(ctx context.Context) (*ModificationPreparer, error) {
	if n == nil || n.store == nil {
		return nil, errors.New("metadata namespace is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n.mutationMu.Lock()
	if err := n.recoveryErrLocked(); err != nil {
		n.mutationMu.Unlock()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		n.mutationMu.Unlock()
		return nil, err
	}
	return &ModificationPreparer{namespace: n}, nil
}

// Abort releases an unused reservation. It is a no-op once Prepare succeeded
// because the returned plan owns the reservation from that point.
func (p *ModificationPreparer) Abort() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return
	}
	p.done = true
	p.mu.Unlock()
	p.namespace.mutationMu.Unlock()
}

// PrepareModification validates and captures one latest-inode modification
// without updating the native engine or publishing RAM. admit, when nonnil,
// runs after the caller's change has passed local validation and before the
// payload is exposed. It must not reenter Namespace or Authority.
//
// The caller must bind the exact Authority application sequence with Bind
// before Publish. Preparation deliberately precedes the shared Authority gate
// so the lock order stays mutationMu before that gate, matching every ordinary
// namespace mutation; taking the gate first would invert it.
func (n *Namespace) PrepareModification(ctx context.Context, inode uint64, admit CommitAdmission, change func(*Entry) error) (*PreparedModification, error) {
	preparer, err := n.BeginPreparedModification(ctx)
	if err != nil {
		return nil, err
	}
	return preparer.Prepare(ctx, inode, admit, change)
}

// Prepare captures the modification payload under the reservation. On error the
// reservation is released, so the caller must not Abort again.
func (p *ModificationPreparer) Prepare(ctx context.Context, inode uint64, admit CommitAdmission, change func(*Entry) error) (*PreparedModification, error) {
	if p == nil || p.namespace == nil {
		return nil, errors.New("metadata namespace is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		p.Abort()
		return nil, err
	}
	if change == nil {
		p.Abort()
		return nil, ErrInvalidEntry
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return nil, ErrPreparedModificationConsumed
	}
	p.mu.Unlock()
	n := p.namespace
	n.mu.RLock()
	old, ok := n.snapshot.Entries[inode]
	entry := cloneEntry(old)
	n.mu.RUnlock()
	if !ok {
		p.Abort()
		return nil, ErrNotFound
	}
	if err := change(&entry); err != nil {
		p.Abort()
		return nil, err
	}
	if entry.Inode != inode {
		p.Abort()
		return nil, errors.New("cannot change inode identity")
	}
	if err := validateName(entry.Name); err != nil && inode != 1 {
		p.Abort()
		return nil, err
	}
	entry, err := prepareEntryUpdate(entry, old)
	if err != nil {
		p.Abort()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		p.Abort()
		return nil, err
	}
	if admit != nil {
		if err := admit(ctx); err != nil {
			p.Abort()
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		p.Abort()
		return nil, err
	}
	previousChunks := map[uint64][]chunk.Ref{inode: append([]chunk.Ref(nil), old.Chunks...)}
	payload, err := n.store.prepareExtra(ctx, []Entry{entry}, nil, 0, previousChunks, nil)
	if err != nil {
		p.Abort()
		return nil, err
	}
	if len(payload) == 0 {
		p.Abort()
		return nil, errors.New("prepared namespace modification has an empty payload")
	}
	if err := ctx.Err(); err != nil {
		p.Abort()
		return nil, err
	}
	p.mu.Lock()
	p.done = true
	p.mu.Unlock()
	return &PreparedModification{namespace: n, inode: inode, entry: cloneEntry(entry), stamp: n.NewWriteStamp(), payload: payload}, nil
}

// PreparedModification is one namespace transaction prepared for an ordered
// Authority range. It owns the namespace mutation reservation until exactly one
// of Publish or Abort is called, keeping the validated old image stable while
// the range acquires quorum and applies its native command.
type PreparedModification struct {
	namespace *Namespace
	inode     uint64
	entry     Entry
	stamp     WriteStamp
	payload   []byte
	sequence  uint64

	mu   sync.Mutex
	done bool
}

// Payload returns the immutable original-format namespace command. The caller
// must treat it as borrowed until Publish or Abort.
func (p *PreparedModification) Payload() []byte {
	if p == nil {
		return nil
	}
	return p.payload
}

// Sequence is the Authority application sequence bound to this plan.
func (p *PreparedModification) Sequence() uint64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sequence
}

// Bind records the exact application sequence assigned by the ordered
// Authority range plan. It runs once, before the proposal, while the range plan
// holds the shared gate. A plan that is never bound cannot publish RAM.
func (p *PreparedModification) Bind(sequence uint64) error {
	if p == nil {
		return ErrPreparedModificationConsumed
	}
	if sequence == 0 {
		return ErrPreparedModificationUnbound
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return ErrPreparedModificationConsumed
	}
	if p.sequence != 0 {
		if p.sequence == sequence {
			return nil
		}
		return ErrPreparedModificationSequence
	}
	p.sequence = sequence
	return nil
}

// Entry returns an owned copy of the prospective inode image.
func (p *PreparedModification) Entry() Entry {
	if p == nil {
		return Entry{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return cloneEntry(p.entry)
}

// Publish installs the prospective RAM image after the ordered Authority range
// reports this exact sequence. A mismatch consumes the plan without publishing.
// Publish never performs I/O or waits for another barrier.
func (p *PreparedModification) Publish(sequence uint64) error {
	if p == nil {
		return ErrPreparedModificationConsumed
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return ErrPreparedModificationConsumed
	}
	bound := p.sequence
	if bound == 0 {
		// An unbound plan keeps its namespace gate; the caller can still Bind
		// it or Abort it once its range plan is known.
		p.mu.Unlock()
		return ErrPreparedModificationUnbound
	}
	p.done = true
	p.mu.Unlock()
	n := p.namespace
	defer func() {
		if recovered := recover(); recovered != nil {
			n.EnterRecovery()
			panic(recovered)
		}
	}()
	defer n.mutationMu.Unlock()
	err := error(nil)
	if sequence != bound {
		err = ErrPreparedModificationSequence
	} else {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.publishEntryLocked(cloneEntry(p.entry))
		n.acceptTimesLocked(p.inode, p.stamp, true, true)
		n.recordChangeLocked(true, Dentry{}, Dentry{}, p.inode)
	}
	return err
}

// Abort releases the mutation reservation and publishes nothing. It is
// idempotent so an error cleanup can follow a caller's explicit abort.
func (p *PreparedModification) Abort() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return
	}
	p.done = true
	p.mu.Unlock()
	p.namespace.mutationMu.Unlock()
}
