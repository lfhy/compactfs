package quota

import (
	"errors"
	"sync"

	"github.com/lfhy/compactfs/fs/meta"
)

// ErrExceeded is returned when a logical write would exceed the
// configured quota. A zero limit means unlimited.
var ErrExceeded = errors.New("fuse quota exceeded")

// State tracks the logical size targets accepted by the storage engine. It
// updates before asynchronous compression starts, so a fast writer cannot
// outrun the quota while worker jobs are still queued.
type State struct {
	mu             sync.Mutex
	limit          int64
	used           int64
	sizes          map[uint64]int64
	pendingCreates map[uint64]int64
}

// NewState initializes quota accounting from the current namespace. Zero means unlimited.
func NewState(limit int64, snapshot meta.Snapshot) *State {
	q := &State{limit: limit, sizes: make(map[uint64]int64), pendingCreates: make(map[uint64]int64)}
	for inode, entry := range snapshot.Entries {
		if entry.Kind != meta.KindFile {
			continue
		}
		q.sizes[inode] = entry.Size
		q.used += entry.Size
	}
	return q
}

// BeginCreate reserves quota for an inode whose namespace transaction has not
// been accepted yet. Reconcile preserves this reservation until the caller
// either commits it after publication or aborts it after a failed transaction.
// This lets CreateFile enforce quota before making a full-size dentry visible
// without adding a second metadata transaction.
func (q *State) BeginCreate(inode uint64, size int64) error {
	if q == nil || size < 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.sizes[inode]; ok {
		return errors.New("quota inode already reserved")
	}
	if q.limit > 0 && q.used+size > q.limit {
		return ErrExceeded
	}
	q.sizes[inode] = size
	q.used += size
	if q.pendingCreates == nil {
		q.pendingCreates = make(map[uint64]int64)
	}
	q.pendingCreates[inode] = size
	return nil
}

// CommitCreate releases only the pending marker. The reservation has already
// been represented in sizes since BeginCreate, so committed usage is unchanged.
func (q *State) CommitCreate(inode uint64) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.pendingCreates, inode)
}

// AbortCreate releases a reservation whose namespace transaction did not
// commit. A published entry must never be aborted; callers use the return value
// of the create transaction to choose CommitCreate or AbortCreate exactly once.
func (q *State) AbortCreate(inode uint64) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.pendingCreates[inode]; !ok {
		return
	}
	q.used -= q.sizes[inode]
	delete(q.sizes, inode)
	delete(q.pendingCreates, inode)
}

func (q *State) Grow(inode uint64, size int64) error {
	if q == nil || size < 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	old := q.sizes[inode]
	if size <= old {
		return nil
	}
	if q.limit > 0 && q.used+size-old > q.limit {
		return ErrExceeded
	}
	q.sizes[inode] = size
	q.used += size - old
	return nil
}

func (q *State) Set(inode uint64, size int64) error {
	if q == nil || size < 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	old := q.sizes[inode]
	if q.limit > 0 && size > old && q.used+size-old > q.limit {
		return ErrExceeded
	}
	q.sizes[inode] = size
	q.used += size - old
	return nil
}

func (q *State) Remove(inode uint64) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used -= q.sizes[inode]
	delete(q.sizes, inode)
	delete(q.pendingCreates, inode)
}

func (q *State) Reconcile(snapshot meta.Snapshot) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used = 0
	next := make(map[uint64]int64)
	for inode, entry := range snapshot.Entries {
		if entry.Kind == meta.KindFile {
			next[inode] = entry.Size
			q.used += entry.Size
		}
	}
	// A snapshot can race a create after admission but before RAM publication.
	// Preserve each pending create's current target (including any growth that
	// already reached the namespace) instead of silently releasing its quota.
	for inode, reserved := range q.pendingCreates {
		current := q.sizes[inode]
		if current < reserved {
			current = reserved
		}
		published := next[inode]
		if published >= current {
			continue
		}
		q.used -= published
		next[inode] = current
		q.used += current
	}
	q.sizes = next
}

func (q *State) LimitBytes() int64 {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.limit
}

// SetLimit preserves current usage. Reducing the limit below usage permits
// reads and shrinking/deletion while denying further growth.
func (q *State) SetLimit(limit int64) error {
	if limit < 0 {
		return errors.New("quota limit must not be negative")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.limit = limit
	return nil
}

func (q *State) UsageBytes() int64 {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used
}
