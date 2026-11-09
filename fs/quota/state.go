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
	mu    sync.Mutex
	limit int64
	used  int64
	sizes map[uint64]int64
}

// NewState initializes quota accounting from the current namespace. Zero means unlimited.
func NewState(limit int64, snapshot meta.Snapshot) *State {
	q := &State{limit: limit, sizes: make(map[uint64]int64)}
	for inode, entry := range snapshot.Entries {
		if entry.Kind != meta.KindFile {
			continue
		}
		q.sizes[inode] = entry.Size
		q.used += entry.Size
	}
	return q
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
}

func (q *State) Reconcile(snapshot meta.Snapshot) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used = 0
	q.sizes = make(map[uint64]int64)
	for inode, entry := range snapshot.Entries {
		if entry.Kind == meta.KindFile {
			q.sizes[inode] = entry.Size
			q.used += entry.Size
		}
	}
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
