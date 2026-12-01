package meta

import (
	"context"
	"errors"
	"sync"
)

// CreatePreparer reserves the namespace mutation order before an ordered
// Authority range is entered. Ordinary creates serialize with mutationMu, so a
// caller planning a create and a dependent writer-lease acquire must reserve
// this first; taking the Authority gate first would invert that order.
type CreatePreparer struct {
	namespace *Namespace
	// claimed makes PrepareSized one-shot before it releases p.mu for local
	// validation and payload construction. working lets a concurrent Abort
	// wait for that operation instead of unlocking mutationMu underneath it.
	mu       sync.Mutex
	claimed  bool
	released bool
	working  chan struct{}
}

// BeginPreparedCreate reserves the process-wide namespace mutation order. It
// performs no I/O and contacts no engine.
func (n *Namespace) BeginPreparedCreate(ctx context.Context) (*CreatePreparer, error) {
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
	return &CreatePreparer{namespace: n, working: make(chan struct{})}, nil
}

// releaseOwned releases the mutation reservation exactly once after failed
// preparation. Successful preparation transfers the reservation to its plan.
func (p *CreatePreparer) releaseOwned() {
	p.mu.Lock()
	if p.released {
		p.mu.Unlock()
		return
	}
	p.released = true
	p.mu.Unlock()
	p.namespace.mutationMu.Unlock()
}

// transferOwned marks the preparer consumed without releasing the reservation.
// The returned PreparedCreate now owns the mutation and directory locks.
func (p *CreatePreparer) transferOwned() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.released {
		p.released = true
	}
}

// Abort releases an unused reservation. It waits for an in-flight PrepareSized
// and is a no-op once that call succeeded, because the returned plan then owns
// the reservation.
func (p *CreatePreparer) Abort() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.released {
		p.mu.Unlock()
		return
	}
	if p.claimed {
		working := p.working
		p.mu.Unlock()
		<-working
		return
	}
	p.released = true
	p.mu.Unlock()
	p.namespace.mutationMu.Unlock()
}

// PrepareSized validates one new file name, allocates its prospective inode and
// captures the deterministic create payload without publishing RAM. admit runs
// after local validation and before the payload is exposed; it must not reenter
// Namespace or Authority. On error the reservation is released and no plan is
// returned.
func (p *CreatePreparer) PrepareSized(ctx context.Context, parent uint64, name string, mode uint32, uid, gid uint32, size int64, admit func(Entry) error) (*PreparedCreate, error) {
	if p == nil || p.namespace == nil {
		return nil, errors.New("metadata namespace is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if p.claimed || p.released {
		p.mu.Unlock()
		return nil, ErrPreparedModificationConsumed
	}
	p.claimed = true
	p.mu.Unlock()
	defer close(p.working)
	if err := ctx.Err(); err != nil {
		p.releaseOwned()
		return nil, err
	}
	if err := validateName(name); err != nil {
		p.releaseOwned()
		return nil, err
	}
	if size < 0 {
		p.releaseOwned()
		return nil, ErrInvalidEntry
	}
	mode &= 0o7777
	if err := validateEntryData(Entry{Kind: KindFile, Mode: mode, Size: size}); err != nil {
		p.releaseOwned()
		return nil, err
	}
	n := p.namespace
	dirLock := &n.dirLocks[parent&255]
	dirLock.Lock()
	fail := func(err error) (*PreparedCreate, error) {
		dirLock.Unlock()
		p.releaseOwned()
		return nil, err
	}
	n.mu.RLock()
	parentEntry, ok := n.snapshot.Entries[parent]
	if !ok || n.snapshot.Orphans[parent] != "" {
		n.mu.RUnlock()
		return fail(ErrNotFound)
	}
	if parentEntry.Kind != KindDirectory {
		n.mu.RUnlock()
		return fail(ErrNotDirectory)
	}
	if _, exists := n.children[parent][name]; exists {
		n.mu.RUnlock()
		return fail(ErrExists)
	}
	inode := n.snapshot.NextInode
	parentEntry = cloneEntry(parentEntry)
	n.mu.RUnlock()
	stamp := n.NewWriteStamp()
	entry := Entry{Inode: inode, Parent: parent, Name: name, Kind: KindFile, Mode: mode, UID: uid, GID: gid, ModTime: stamp.ModTime, AccessTime: stamp.ModTime, ChangeTime: stamp.ChangeTime, Size: size}
	parentEntry.ModTime, parentEntry.ChangeTime = stamp.ModTime, stamp.ChangeTime
	if admit != nil {
		if err := admit(cloneEntry(entry)); err != nil {
			return fail(err)
		}
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	payload, err := n.store.prepareCreate(ctx, entry, parentEntry, inode+1)
	if err != nil {
		return fail(err)
	}
	if len(payload) == 0 {
		return fail(errors.New("prepared namespace create has an empty payload"))
	}
	// Ownership of mutationMu passes to the returned plan. The preparer's
	// Abort remains a no-op and can never unlock the plan's gate.
	p.transferOwned()
	return &PreparedCreate{
		namespace: n, dirLock: dirLock, inode: inode, entry: cloneEntry(entry), parent: cloneEntry(parentEntry),
		stamp: stamp, payload: payload,
	}, nil
}

// PreparedCreate is one namespace create prepared for an ordered Authority
// range. It holds the mutation reservation until Publish or Abort.
type PreparedCreate struct {
	namespace *Namespace
	dirLock   *sync.Mutex
	inode     uint64
	entry     Entry
	parent    Entry
	stamp     WriteStamp
	payload   []byte
	sequence  uint64

	mu   sync.Mutex
	done bool
}

func (p *PreparedCreate) Payload() []byte {
	if p == nil {
		return nil
	}
	return p.payload
}
func (p *PreparedCreate) Inode() uint64 {
	if p == nil {
		return 0
	}
	return p.inode
}
func (p *PreparedCreate) Entry() Entry {
	if p == nil {
		return Entry{}
	}
	return cloneEntry(p.entry)
}

// BoundSequence returns the exact Authority sequence bound by Bind. Zero means
// the plan still owns its namespace reservation but cannot publish RAM.
func (p *PreparedCreate) BoundSequence() uint64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sequence
}

func (p *PreparedCreate) Bind(sequence uint64) error {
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

// Publish installs the dentry, inode, parent attributes and allocator high-water
// mark after the whole ordered range durably applied this plan's sequence.
func (p *PreparedCreate) Publish(sequence uint64) error {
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
		p.mu.Unlock()
		return ErrPreparedModificationUnbound
	}
	p.done = true
	p.mu.Unlock()
	err := error(nil)
	if sequence != bound {
		err = ErrPreparedModificationSequence
		// A mismatched caller cannot prove this prospective inode absent from
		// the already-submitted native prefix. Keep it allocated while the
		// sticky poison blocks reuse until restart reconstructs the engine.
		n := p.namespace
		n.mu.Lock()
		if n.snapshot.NextInode <= p.inode {
			n.snapshot.NextInode = p.inode + 1
		}
		n.mu.Unlock()
		p.namespace.EnterRecovery()
	} else {
		n := p.namespace
		n.mu.Lock()
		if n.snapshot.NextInode <= p.inode {
			n.snapshot.NextInode = p.inode + 1
		}
		n.publishEntryLocked(cloneEntry(p.entry))
		n.publishEntryLocked(cloneEntry(p.parent))
		n.acceptTimesLocked(p.inode, p.stamp, true, true)
		n.acceptTimesLocked(p.parent.Inode, p.stamp, true, true)
		n.addDentryLocked(Dentry{Parent: p.entry.Parent, Name: p.entry.Name, Inode: p.inode})
		n.recordChangeLocked(true, Dentry{Parent: p.entry.Parent, Name: p.entry.Name, Inode: p.inode}, Dentry{}, p.entry.Parent, p.inode)
		n.mu.Unlock()
	}
	p.dirLock.Unlock()
	p.namespace.mutationMu.Unlock()
	return err
}

func (p *PreparedCreate) Abort() {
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
	p.dirLock.Unlock()
	p.namespace.mutationMu.Unlock()
}

// AbandonIndeterminate releases reservations after the Authority accepted a
// proposal but its outcome is unknown. It never publishes the dentry. The
// prospective inode remains skipped in RAM so a later create cannot reuse an
// inode which may still appear when the ordered prefix is replayed.
func (p *PreparedCreate) AbandonIndeterminate() {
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
	p.namespace.mu.Lock()
	if p.namespace.snapshot.NextInode <= p.inode {
		p.namespace.snapshot.NextInode = p.inode + 1
	}
	p.namespace.mu.Unlock()
	p.namespace.EnterRecovery()
	p.dirLock.Unlock()
	p.namespace.mutationMu.Unlock()
}

// FailClosed applies the namespace fail-stop even after a successful Publish.
// That case means the durable name exists but its caller could not receive the
// created handle; continuing name mutations would make the client-visible
// outcome ambiguous until restart reconstructs the authoritative image.
func (p *PreparedCreate) FailClosed() {
	if p == nil {
		return
	}
	p.namespace.EnterRecovery()
}
