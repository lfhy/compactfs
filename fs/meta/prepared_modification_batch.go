package meta

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/lfhy/compactfs/fs/chunk"
)

// MaxPreparedModificationBatch bounds one prepared namespace update range. It
// matches the create batch bound so a single ordered Authority range stays
// below the command and payload ceilings.
const MaxPreparedModificationBatch = 8

// ErrPreparedModificationBatchPanic reports that installing an already-durable
// namespace update batch panicked. The namespace enters its sticky recovery
// barrier because native metadata, not process memory, is authoritative.
var ErrPreparedModificationBatchPanic = errors.New("prepared namespace modification batch publication panicked")

// ModificationBatchItem captures one inode image to validate and encode under
// the shared namespace mutation reservation. Change must only edit data and
// attributes; prepareEntryUpdate restores topology from the captured old image.
type ModificationBatchItem struct {
	Inode  uint64
	Admit  CommitAdmission
	Change func(*Entry) error
}

// PrepareBatch validates and captures K existing inode updates as one native
// namespace command under the already-held mutation reservation. This is the
// multi-inode counterpart of Prepare and avoids taking the process-wide
// mutation gate once per inode. On error the reservation is released.
func (p *ModificationPreparer) PrepareBatch(ctx context.Context, items []ModificationBatchItem) (batch *PreparedModificationBatch, err error) {
	if p == nil || p.namespace == nil {
		return nil, errors.New("metadata namespace is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(items) < 1 || len(items) > MaxPreparedModificationBatch {
		p.Abort()
		return nil, fmt.Errorf("prepared modification batch size %d outside 1..%d", len(items), MaxPreparedModificationBatch)
	}
	success := false
	defer func() {
		if !success {
			p.Abort()
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return nil, ErrPreparedModificationConsumed
	}
	p.mu.Unlock()

	n := p.namespace
	entries := make([]Entry, len(items))
	previousChunks := make(map[uint64][]chunk.Ref, len(items))
	seen := make(map[uint64]struct{}, len(items))
	for index, item := range items {
		if item.Inode == 0 || item.Change == nil {
			return nil, ErrInvalidEntry
		}
		if _, duplicate := seen[item.Inode]; duplicate {
			return nil, ErrInvalidEntry
		}
		seen[item.Inode] = struct{}{}
		n.mu.RLock()
		old, ok := n.snapshot.Entries[item.Inode]
		entry := cloneEntry(old)
		n.mu.RUnlock()
		if !ok {
			return nil, ErrNotFound
		}
		if err := item.Change(&entry); err != nil {
			return nil, err
		}
		if entry.Inode != item.Inode {
			return nil, errors.New("cannot change inode identity")
		}
		if err := validateName(entry.Name); err != nil && item.Inode != 1 {
			return nil, err
		}
		entry, err = prepareEntryUpdate(entry, old)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if item.Admit != nil {
			if err := item.Admit(ctx); err != nil {
				return nil, err
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entries[index] = entry
		previousChunks[item.Inode] = append([]chunk.Ref(nil), old.Chunks...)
	}
	payload, err := n.store.prepareExtra(ctx, entries, nil, 0, previousChunks, nil)
	if err != nil {
		return nil, err
	}
	if len(payload) == 0 {
		return nil, errors.New("prepared namespace modification batch has an empty payload")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.done = true
	p.mu.Unlock()
	success = true
	return &PreparedModificationBatch{
		namespace: n,
		entries:   entries,
		stamp:     n.NewWriteStamp(),
		payload:   payload,
	}, nil
}

// PreparedModificationBatch owns one namespace mutation reservation and one
// native command for K existing inodes. Publish installs every prospective image
// only when the caller supplies the exact sequence bound by Bind.
type PreparedModificationBatch struct {
	namespace *Namespace
	entries   []Entry
	stamp     WriteStamp
	payload   []byte
	sequence  uint64

	mu   sync.Mutex
	done bool
}

// Payload returns the immutable native namespace command. The caller must treat
// it as borrowed until Publish or Abort.
func (p *PreparedModificationBatch) Payload() []byte {
	if p == nil {
		return nil
	}
	return p.payload
}

// Len reports the number of inode images in the command.
func (p *PreparedModificationBatch) Len() int {
	if p == nil {
		return 0
	}
	return len(p.entries)
}

// Entries returns owned prospective inode images in command order.
func (p *PreparedModificationBatch) Entries() []Entry {
	if p == nil {
		return nil
	}
	out := make([]Entry, len(p.entries))
	for index, entry := range p.entries {
		out[index] = cloneEntry(entry)
	}
	return out
}

// Bind records the exact Authority application sequence of this batch's one
// native namespace command. Repeating the same binding is idempotent.
func (p *PreparedModificationBatch) Bind(sequence uint64) error {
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

// Publish installs all K complete inode images after the ordered range reports
// the exact bound sequence. Lock release is deferred: a panic after the durable
// command commits must not leave the mutation reservation or namespace lock
// held. A panic or sequence mismatch enters the sticky recovery barrier.
func (p *PreparedModificationBatch) Publish(sequence uint64) error {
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

	n := p.namespace
	defer func() {
		if recovered := recover(); recovered != nil {
			n.EnterRecovery()
			panic(errors.Join(ErrPreparedModificationBatchPanic, fmt.Errorf("%v", recovered)))
		}
	}()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if sequence != bound {
		n.EnterRecovery()
		return ErrPreparedModificationSequence
	}
	for _, entry := range p.entries {
		n.publishEntryLocked(cloneEntry(entry))
		n.acceptTimesLocked(entry.Inode, p.stamp, true, true)
	}
	inodes := make([]uint64, len(p.entries))
	for index, entry := range p.entries {
		inodes[index] = entry.Inode
	}
	n.recordChangeLocked(true, Dentry{}, Dentry{}, inodes...)
	return nil
}

// Abort releases the namespace mutation reservation and publishes nothing. It
// is idempotent so caller cleanup can follow an explicit abort.
func (p *PreparedModificationBatch) Abort() {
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
