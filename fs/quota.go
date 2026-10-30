package fs

import (
	"errors"
	"sync"

	"github.com/lfhy/compactfs/metadata"
)

// ErrQuotaExceeded is returned when a logical FUSE write would exceed the
// configured quota. A zero limit means unlimited.
var ErrQuotaExceeded = errors.New("fuse quota exceeded")

// quotaState tracks the logical size targets accepted by the FUSE layer. It
// updates before asynchronous compression starts, so a fast writer cannot
// outrun the quota while worker jobs are still queued.
type quotaState struct {
	mu    sync.Mutex
	limit int64
	used  int64
	sizes map[uint64]int64
}

func newQuotaState(limit int64, snapshot metadata.Snapshot) *quotaState {
	q := &quotaState{limit: limit, sizes: make(map[uint64]int64)}
	for inode, entry := range snapshot.Entries {
		if entry.Kind != metadata.KindFile {
			continue
		}
		q.sizes[inode] = entry.Size
		q.used += entry.Size
	}
	return q
}

func (q *quotaState) grow(inode uint64, size int64) error {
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
		return ErrQuotaExceeded
	}
	q.sizes[inode] = size
	q.used += size - old
	return nil
}

func (q *quotaState) set(inode uint64, size int64) error {
	if q == nil || size < 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	old := q.sizes[inode]
	if q.limit > 0 && size > old && q.used+size-old > q.limit {
		return ErrQuotaExceeded
	}
	q.sizes[inode] = size
	q.used += size - old
	return nil
}

func (q *quotaState) remove(inode uint64) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used -= q.sizes[inode]
	delete(q.sizes, inode)
}

func (q *quotaState) reconcile(snapshot metadata.Snapshot) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.used = 0
	q.sizes = make(map[uint64]int64)
	for inode, entry := range snapshot.Entries {
		if entry.Kind == metadata.KindFile {
			q.sizes[inode] = entry.Size
			q.used += entry.Size
		}
	}
}

func (q *quotaState) limitBytes() int64 {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.limit
}

func (q *quotaState) usageBytes() int64 {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used
}
