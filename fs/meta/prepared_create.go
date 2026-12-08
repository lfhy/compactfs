package meta

import (
	"context"
	"errors"
	"sync"
)

// CreatePreparer reserves the namespace mutation order before an ordered
// Authority range is entered. It takes the shared side of mutationMu so
// unrelated creates proceed concurrently while structural mutations (rename,
// unlink, chunk-manifest updates) still exclude the whole range. A caller
// planning a create and a dependent writer-lease acquire must reserve this
// first; taking the Authority gate first would invert that order.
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

// BeginPreparedCreate takes the shared namespace mutation gate. The actual name
// and inode reservation happens in PrepareSized under the short directory lock;
// this call performs no I/O and contacts no engine.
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
	n.mutationMu.RLock()
	if err := n.recoveryErrLocked(); err != nil {
		n.mutationMu.RUnlock()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		n.mutationMu.RUnlock()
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
	p.namespace.mutationMu.RUnlock()
}

// transferOwned marks the preparer consumed without releasing the reservation.
// The returned PreparedCreate now owns the shared mutation read gate and the
// name/inode reservation.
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
	p.namespace.mutationMu.RUnlock()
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
	n.mu.Lock()
	parentEntry, ok := n.snapshot.Entries[parent]
	if !ok || n.snapshot.Orphans[parent] != "" {
		n.mu.Unlock()
		dirLock.Unlock()
		p.releaseOwned()
		return nil, ErrNotFound
	}
	if parentEntry.Kind != KindDirectory {
		n.mu.Unlock()
		dirLock.Unlock()
		p.releaseOwned()
		return nil, ErrNotDirectory
	}
	if _, exists := n.children[parent][name]; exists {
		n.mu.Unlock()
		dirLock.Unlock()
		p.releaseOwned()
		return nil, ErrExists
	}
	if _, pending := n.pendingCreates[parent][name]; pending {
		n.mu.Unlock()
		dirLock.Unlock()
		p.releaseOwned()
		return nil, ErrExists
	}
	// Reserve the name and inode before leaving the short directory critical
	// section. The ordered Authority range can then run concurrently with
	// unrelated creates while structural mutations still wait on mutationMu.
	inode := n.reserveCreatesLocked(parent, []string{name}, 1)
	parentEntry = cloneEntry(parentEntry)
	n.mu.Unlock()
	dirLock.Unlock()
	fail := func(err error) (*PreparedCreate, error) {
		n.releaseCreates(parent, []string{name})
		p.releaseOwned()
		return nil, err
	}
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
	// Ownership of the mutation read gate and the name/inode reservation passes
	// to the returned plan. The preparer's Abort remains a no-op and can never
	// release the plan's gate.
	p.transferOwned()
	return &PreparedCreate{
		namespace: n, names: []string{name}, inode: inode, entry: cloneEntry(entry), parent: cloneEntry(parentEntry),
		stamp: stamp, payload: payload,
	}, nil
}

// PreparedCreate is one namespace create prepared for an ordered Authority
// range. It holds the mutation reservation until Publish or Abort.
type PreparedCreate struct {
	namespace *Namespace
	names     []string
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
		// Concurrent creates may publish out of Authority-sequence order. Never
		// move the shared parent's timestamps backwards; the durable image sees
		// the ordered commands and this keeps RAM converged with it.
		if current, ok := n.snapshot.Entries[p.parent.Inode]; ok {
			if p.stamp.ModTime.After(current.ModTime) {
				current.ModTime = p.stamp.ModTime
			}
			if p.stamp.ChangeTime.After(current.ChangeTime) {
				current.ChangeTime = p.stamp.ChangeTime
			}
			n.publishEntryLocked(current)
		} else {
			n.publishEntryLocked(cloneEntry(p.parent))
		}
		n.acceptTimesLocked(p.inode, p.stamp, true, true)
		n.acceptTimesLocked(p.parent.Inode, p.stamp, true, true)
		n.addDentryLocked(Dentry{Parent: p.entry.Parent, Name: p.entry.Name, Inode: p.inode})
		n.recordChangeLocked(true, Dentry{Parent: p.entry.Parent, Name: p.entry.Name, Inode: p.inode}, Dentry{}, p.entry.Parent, p.inode)
		n.mu.Unlock()
	}
	p.namespace.releaseCreates(p.entry.Parent, p.names)
	p.namespace.mutationMu.RUnlock()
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
	p.namespace.releaseCreates(p.entry.Parent, p.names)
	p.namespace.mutationMu.RUnlock()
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
	p.namespace.releaseCreates(p.entry.Parent, p.names)
	p.namespace.mutationMu.RUnlock()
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
