package core

import (
	"sync/atomic"
	"syscall"
)

// BorrowedReadResult retains a read-only view of a decoded cache buffer. The
// caller must finish consuming Bytes before Done and must not modify the view.
// Eviction only removes the cache's reference; a result keeps the buffer live.
// Do not copy the result or call its methods concurrently.
type BorrowedReadResult struct {
	data   []byte
	budget *readBorrowBudget
	charge int64
}

func (r *BorrowedReadResult) Size() int                            { return len(r.data) }
func (r *BorrowedReadResult) Bytes([]byte) ([]byte, syscall.Errno) { return r.data, 0 }

func (r *BorrowedReadResult) Done() {
	if r.budget != nil {
		budget := r.budget
		r.budget, r.data = nil, nil
		budget.inFlight.Add(-r.charge)
	}
}

type readBorrowBudget struct {
	limit      atomic.Int64 // negative after close; resize cannot reopen it
	inFlight   atomic.Int64
	peak       atomic.Int64
	operations atomic.Int64
	bytes      atomic.Int64
}

func (b *readBorrowBudget) resize(limit int64) {
	for old := b.limit.Load(); old >= 0; old = b.limit.Load() {
		if b.limit.CompareAndSwap(old, limit) {
			return
		}
	}
}

func (b *readBorrowBudget) close() { b.limit.Store(-1) }

func (b *readBorrowBudget) retain(data []byte, start, length int) *BorrowedReadResult {
	// Each reply can keep a whole backing allocation alive after eviction.
	// Charge it in full even if another reply already refers to the same chunk.
	charge := int64(cap(data))
	for used := b.inFlight.Load(); charge <= b.limit.Load()-used; used = b.inFlight.Load() {
		current := used + charge
		if !b.inFlight.CompareAndSwap(used, current) {
			continue
		}
		// Resize or close can race with the reservation. Recheck before
		// publishing; already admitted replies stay live until Done.
		if current > b.limit.Load() {
			b.inFlight.Add(-charge)
			return nil
		}
		for peak := b.peak.Load(); current > peak && !b.peak.CompareAndSwap(peak, current); peak = b.peak.Load() {
		}
		b.operations.Add(1)
		b.bytes.Add(int64(length))
		end := start + length
		return &BorrowedReadResult{data: data[start:end:end], budget: b, charge: charge}
	}
	return nil
}
