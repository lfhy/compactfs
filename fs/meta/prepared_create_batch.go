package meta

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// MaxPreparedCreateBatch bounds one namespace create reservation. The limit
// keeps one Authority range comfortably below its command/payload ceilings and
// prevents an unbounded caller from holding the namespace mutation gate.
const MaxPreparedCreateBatch = 8

// ErrPreparedCreateBatchPanic reports that installing an already-committed
// namespace create batch panicked. The namespace enters its sticky recovery
// barrier because the durable image, not process memory, is authoritative.
var ErrPreparedCreateBatchPanic = errors.New("prepared namespace create batch publication panicked")

// CreateBatchItem describes one regular file in a prepared create batch.
// Parent is zero for the scalar same-parent form; the multi-parent form
// requires every item to name its directory explicitly.
type CreateBatchItem struct {
	Parent uint64
	Name   string
	Mode   uint32
	UID    uint32
	GID    uint32
	Size   int64
}

// CreateBatchAdmission owns one member's provisional accounting. Rollback is
// called only when Meta proves the namespace command cannot appear. Conserve is
// called when an ordered range or sequence mismatch may contain any member, so
// callers must keep conservative accounting instead of releasing reservations.
// A successful Publish transfers ownership to the caller, which commits each
// admitted resource with the published entry. Implementations must not reenter
// Namespace, Engine or this plan; the namespace mutation and directory gates
// remain held while callbacks run.
type CreateBatchAdmission interface {
	Rollback()
	Conserve()
}

// PrepareSizedBatch validates, admits, allocates and encodes up to
// MaxPreparedCreateBatch files under one parent as one deterministic namespace
// command. It exposes no RAM entry before Publish. admit runs once per
// prospective entry in input order while the namespace and directory locks are
// held; a refusal or payload error rolls back every completed admission.
func (p *CreatePreparer) PrepareSizedBatch(ctx context.Context, parent uint64, items []CreateBatchItem, admit func(Entry) (CreateBatchAdmission, error)) (*PreparedCreateBatch, error) {
	return p.prepareSizedBatch(ctx, parent, items, admit, false)
}

// PrepareSizedBatchMultiParent is the multi-directory form of
// PrepareSizedBatch. Every item names its parent explicitly and the complete
// set still occupies one native namespace command and one inode range, so a
// batch of files spread over several directories remains a single ordered
// mutation. Directory locks are acquired in canonical order.
func (p *CreatePreparer) PrepareSizedBatchMultiParent(ctx context.Context, items []CreateBatchItem, admit func(Entry) (CreateBatchAdmission, error)) (*PreparedCreateBatch, error) {
	return p.prepareSizedBatch(ctx, 0, items, admit, true)
}

func (p *CreatePreparer) prepareSizedBatch(ctx context.Context, defaultParent uint64, items []CreateBatchItem, admit func(Entry) (CreateBatchAdmission, error), allowMultipleParents bool) (*PreparedCreateBatch, error) {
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
	if len(items) == 0 || len(items) > MaxPreparedCreateBatch {
		p.releaseOwned()
		return nil, fmt.Errorf("prepared create batch size %d outside 1..%d", len(items), MaxPreparedCreateBatch)
	}
	if err := ctx.Err(); err != nil {
		p.releaseOwned()
		return nil, err
	}
	validated := make([]CreateBatchItem, len(items))
	namesByParent := make(map[uint64]map[string]struct{})
	parentSet := make(map[uint64]struct{})
	for index, item := range items {
		parent := defaultParent
		if allowMultipleParents {
			if item.Parent == 0 {
				p.releaseOwned()
				return nil, ErrInvalidEntry
			}
			parent = item.Parent
		} else if item.Parent != 0 && item.Parent != defaultParent {
			p.releaseOwned()
			return nil, ErrInvalidEntry
		}
		if err := validateName(item.Name); err != nil {
			p.releaseOwned()
			return nil, err
		}
		names := namesByParent[parent]
		if names == nil {
			names = make(map[string]struct{})
			namesByParent[parent] = names
		}
		if _, duplicate := names[item.Name]; duplicate {
			p.releaseOwned()
			return nil, ErrExists
		}
		names[item.Name] = struct{}{}
		if item.Size < 0 {
			p.releaseOwned()
			return nil, ErrInvalidEntry
		}
		item.Parent = parent
		item.Mode &= 0o7777
		if err := validateEntryData(Entry{Kind: KindFile, Mode: item.Mode, Size: item.Size}); err != nil {
			p.releaseOwned()
			return nil, err
		}
		validated[index] = item
		parentSet[parent] = struct{}{}
	}
	parents := make([]uint64, 0, len(parentSet))
	for parent := range parentSet {
		parents = append(parents, parent)
	}
	sort.Slice(parents, func(i, j int) bool { return parents[i] < parents[j] })

	n := p.namespace
	lockIndexes := make([]int, 0, len(parents))
	seenLocks := make(map[int]struct{}, len(parents))
	for _, parent := range parents {
		index := int(parent & 255)
		if _, seen := seenLocks[index]; seen {
			continue
		}
		seenLocks[index] = struct{}{}
		lockIndexes = append(lockIndexes, index)
	}
	sort.Ints(lockIndexes)
	for _, index := range lockIndexes {
		n.dirLocks[index].Lock()
	}
	unlockDirs := func() {
		for index := len(lockIndexes) - 1; index >= 0; index-- {
			n.dirLocks[lockIndexes[index]].Unlock()
		}
	}

	admissions := make([]CreateBatchAdmission, 0, len(items))
	rollbackAdmissions := func() {
		for index := len(admissions) - 1; index >= 0; index-- {
			admissions[index].Rollback()
		}
		admissions = nil
	}
	abort := func(err error) (*PreparedCreateBatch, error) {
		rollbackAdmissions()
		p.releaseOwned()
		return nil, err
	}
	n.mu.Lock()
	parentEntries := make(map[uint64]Entry, len(parents))
	for _, parent := range parents {
		parentEntry, ok := n.snapshot.Entries[parent]
		if !ok || n.snapshot.Orphans[parent] != "" {
			n.mu.Unlock()
			unlockDirs()
			return abort(ErrNotFound)
		}
		if parentEntry.Kind != KindDirectory {
			n.mu.Unlock()
			unlockDirs()
			return abort(ErrNotDirectory)
		}
		parentEntries[parent] = cloneEntry(parentEntry)
	}
	for _, item := range validated {
		if _, exists := n.children[item.Parent][item.Name]; exists {
			n.mu.Unlock()
			unlockDirs()
			return abort(ErrExists)
		}
		if _, pending := n.pendingCreates[item.Parent][item.Name]; pending {
			n.mu.Unlock()
			unlockDirs()
			return abort(ErrExists)
		}
	}
	if n.pendingCreates == nil {
		n.pendingCreates = make(map[uint64]map[string]struct{})
	}
	for _, item := range validated {
		bucket := n.pendingCreates[item.Parent]
		if bucket == nil {
			bucket = make(map[string]struct{})
			n.pendingCreates[item.Parent] = bucket
		}
		bucket[item.Name] = struct{}{}
	}
	firstInode := n.snapshot.NextInode
	n.snapshot.NextInode += uint64(len(validated))
	n.mu.Unlock()
	unlockDirs()
	reservedNamesByParent := make(map[uint64][]string, len(parents))
	for _, item := range validated {
		reservedNamesByParent[item.Parent] = append(reservedNamesByParent[item.Parent], item.Name)
	}
	fail := func(err error) (*PreparedCreateBatch, error) {
		for _, parent := range parents {
			n.releaseCreates(parent, reservedNamesByParent[parent])
		}
		return abort(err)
	}
	stamp := n.NewWriteStamp()
	entries := make([]Entry, len(validated))
	for index, item := range validated {
		entries[index] = Entry{
			Inode: firstInode + uint64(index), Parent: item.Parent, Name: item.Name,
			Kind: KindFile, Mode: item.Mode, UID: item.UID, GID: item.GID,
			ModTime: stamp.ModTime, AccessTime: stamp.ModTime, ChangeTime: stamp.ChangeTime,
			Size: item.Size,
		}
		if admit != nil {
			admission, err := admit(cloneEntry(entries[index]))
			if err != nil {
				if admission != nil {
					admission.Rollback()
				}
				return fail(err)
			}
			if admission != nil {
				admissions = append(admissions, admission)
			}
		}
	}
	parentsOut := make([]Entry, 0, len(parents))
	for _, parent := range parents {
		entry := parentEntries[parent]
		entry.ModTime, entry.ChangeTime = stamp.ModTime, stamp.ChangeTime
		parentsOut = append(parentsOut, entry)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	payload, err := n.store.prepareCreatesWithParents(ctx, entries, parentsOut, firstInode+uint64(len(entries)))
	if err != nil {
		return fail(err)
	}
	if len(payload) == 0 {
		return fail(errors.New("prepared namespace create batch has an empty payload"))
	}
	p.transferOwned()
	return &PreparedCreateBatch{
		namespace: n, entries: entries, parents: parentsOut, namesByParent: reservedNamesByParent,
		stamp: stamp, payload: payload, admissions: admissions,
	}, nil
}

// PreparedCreateBatch owns one namespace mutation reservation for several
// same-parent creates encoded in one native command. The command has one exact
// Authority sequence; Publish publishes all members only when that sequence
// matches.
type PreparedCreateBatch struct {
	namespace     *Namespace
	entries       []Entry
	parents       []Entry
	namesByParent map[uint64][]string
	stamp         WriteStamp
	payload       []byte
	sequence      uint64
	admissions    []CreateBatchAdmission

	mu   sync.Mutex
	done bool
}

func (p *PreparedCreateBatch) Payload() []byte {
	if p == nil {
		return nil
	}
	return p.payload
}

func (p *PreparedCreateBatch) Len() int {
	if p == nil {
		return 0
	}
	return len(p.entries)
}

func (p *PreparedCreateBatch) Entries() []Entry {
	if p == nil {
		return nil
	}
	out := make([]Entry, len(p.entries))
	for index, entry := range p.entries {
		out[index] = cloneEntry(entry)
	}
	return out
}

// BoundSequence returns the one native namespace sequence bound by Bind. Zero
// means the plan is unbound; this observation is not a durability proof.
func (p *PreparedCreateBatch) BoundSequence() uint64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sequence
}

// Bind records the exact Authority sequence occupied by the batch's single
// native namespace command. Repeating the identical binding is idempotent.
func (p *PreparedCreateBatch) Bind(sequence uint64) error {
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
	if p.sequence == 0 {
		p.sequence = sequence
		return nil
	}
	if p.sequence != sequence {
		return ErrPreparedModificationSequence
	}
	return nil
}

// Publish installs every dentry, inode and the shared parent only when the
// caller-provided sequence equals the one native command binding. A mismatch
// cannot prove the command absent, so it skips the complete inode range,
// conserves every admission and enters the sticky recovery barrier. Lock
// release is deferred: a panic while installing the already-durable inode
// range must not leave the namespace mutation gate or name reservation held.
func (p *PreparedCreateBatch) Publish(sequence uint64) (err error) {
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
	exact := sequence == bound
	admissions := p.admissions
	p.admissions = nil
	p.done = true
	p.mu.Unlock()
	n := p.namespace
	defer func() {
		for _, parent := range p.parents {
			if names := p.namesByParent[parent.Inode]; len(names) > 0 {
				n.releaseCreates(parent.Inode, names)
			}
		}
	}()
	defer n.mutationMu.RUnlock()
	panicked := false
	func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		defer func() {
			if recovered := recover(); recovered != nil {
				panicked = true
			}
		}()
		last := p.entries[len(p.entries)-1].Inode
		if n.snapshot.NextInode <= last {
			n.snapshot.NextInode = last + 1
		}
		if exact {
			for _, entry := range p.entries {
				n.publishEntryLocked(cloneEntry(entry))
				n.acceptTimesLocked(entry.Inode, p.stamp, true, true)
				n.addDentryLocked(Dentry{Parent: entry.Parent, Name: entry.Name, Inode: entry.Inode})
			}
			for _, parent := range p.parents {
				if current, ok := n.snapshot.Entries[parent.Inode]; ok {
					if p.stamp.ModTime.After(current.ModTime) {
						current.ModTime = p.stamp.ModTime
					}
					if p.stamp.ChangeTime.After(current.ChangeTime) {
						current.ChangeTime = p.stamp.ChangeTime
					}
					n.publishEntryLocked(current)
				} else {
					n.publishEntryLocked(cloneEntry(parent))
				}
				n.acceptTimesLocked(parent.Inode, p.stamp, true, true)
			}
			n.recordCreateBatchChangesLocked(p.entries)
		}
	}()
	if panicked {
		// The native command may already be durable and some entries may be
		// visible. They cannot be rolled back online; conserve the
		// provisional quota and stop new mutations until restart rebuilds
		// the authoritative image.
		conserveAdmissions(admissions)
		n.EnterRecovery()
		return ErrPreparedCreateBatchPanic
	}
	if !exact {
		conserveAdmissions(admissions)
		n.EnterRecovery()
		return ErrPreparedModificationSequence
	}
	return nil
}

func (p *PreparedCreateBatch) Abort() {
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
	rollbackAdmissions := p.admissions
	p.admissions = nil
	for index := len(rollbackAdmissions) - 1; index >= 0; index-- {
		rollbackAdmissions[index].Rollback()
	}
	for _, parent := range p.parents {
		p.namespace.releaseCreates(parent.Inode, p.namesByParent[parent.Inode])
	}
	p.namespace.mutationMu.RUnlock()
}

// AbandonIndeterminate releases the batch after an unknown Authority outcome.
// Every prospective inode is skipped and the namespace becomes read-only until
// restart reconstructs the durable image.
func (p *PreparedCreateBatch) AbandonIndeterminate() {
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
	conserveAdmissions(p.admissions)
	p.admissions = nil
	p.namespace.mu.Lock()
	last := p.entries[len(p.entries)-1].Inode
	if p.namespace.snapshot.NextInode <= last {
		p.namespace.snapshot.NextInode = last + 1
	}
	p.namespace.mu.Unlock()
	p.namespace.EnterRecovery()
	for _, parent := range p.parents {
		p.namespace.releaseCreates(parent.Inode, p.namesByParent[parent.Inode])
	}
	p.namespace.mutationMu.RUnlock()
}

func (p *PreparedCreateBatch) FailClosed() {
	if p == nil {
		return
	}
	p.AbandonIndeterminate()
	p.namespace.EnterRecovery()
}

func conserveAdmissions(admissions []CreateBatchAdmission) {
	for index := len(admissions) - 1; index >= 0; index-- {
		admissions[index].Conserve()
	}
}
