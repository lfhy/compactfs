package core

import (
	"context"
	"sync"

	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
)

// RawRefillStats counts optional SSD fills independently of durable writes.
// PendingBytes includes the active fill and every queued immutable raw slice.
type RawRefillStats struct {
	CapacityBytes int64 `json:"capacity_bytes"`
	PendingBytes  int64 `json:"pending_bytes"`
	Pending       int   `json:"pending"`
	Submitted     int64 `json:"submitted"`
	Completed     int64 `json:"completed"`
	Bytes         int64 `json:"bytes"`
	Skipped       int64 `json:"skipped"`
	Errors        int64 `json:"errors"`
}

type rawFill struct {
	ref  chunk.Ref
	data []byte
}

type rawRefiller struct {
	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	closed  bool
	wg      sync.WaitGroup
	queue   chan rawFill
	pending map[string]struct{}
	stats   RawRefillStats
	put     func(context.Context, string, []byte) (bool, error)
}

func newRawRefiller(store *writer.Store, bytes int64) *rawRefiller {
	return startRawRefiller(store.PutClean, bytes)
}

func startRawRefiller(put func(context.Context, string, []byte) (bool, error), bytes int64) *rawRefiller {
	ctx, cancel := context.WithCancel(context.Background())
	r := &rawRefiller{ctx: ctx, cancel: cancel, queue: make(chan rawFill, 8),
		pending: make(map[string]struct{}), stats: RawRefillStats{CapacityBytes: bytes}, put: put}
	r.wg.Add(1)
	go r.run()
	return r
}

// offer retains an immutable decoded slice without copying or blocking a read.
// The byte limit includes the running job; a single worker bounds competing
// SSD I/O. PutClean gives dirty writers priority and verifies content hashes.
func (r *rawRefiller) offer(ref chunk.Ref, data []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, exists := r.pending[ref.Hash]
	if r.closed || exists || int64(len(data)) != ref.RawSize ||
		ref.RawSize > r.stats.CapacityBytes-r.stats.PendingBytes {
		r.stats.Skipped++
		return
	}
	select {
	case r.queue <- rawFill{ref: ref, data: data}:
		r.pending[ref.Hash] = struct{}{}
		r.stats.PendingBytes += int64(len(data))
		r.stats.Submitted++
	default:
		r.stats.Skipped++
	}
}

func (r *rawRefiller) run() {
	defer r.wg.Done()
	for {
		select {
		case <-r.ctx.Done():
			return
		case fill := <-r.queue:
			if r.ctx.Err() != nil {
				return
			}
			written, err := r.put(r.ctx, fill.ref.Hash, fill.data)
			r.mu.Lock()
			delete(r.pending, fill.ref.Hash)
			r.stats.PendingBytes -= int64(len(fill.data))
			switch {
			case err != nil:
				r.stats.Errors++
			case written:
				r.stats.Completed++
				r.stats.Bytes += int64(len(fill.data))
			default:
				r.stats.Skipped++
			}
			r.mu.Unlock()
		}
	}
}

func (r *rawRefiller) snapshot() RawRefillStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	stats := r.stats
	stats.Pending = len(r.pending)
	return stats
}

func (r *rawRefiller) close() {
	r.mu.Lock()
	r.closed = true
	r.cancel()
	r.mu.Unlock()
	r.wg.Wait()
	r.mu.Lock()
	for len(r.queue) > 0 {
		<-r.queue
	}
	r.stats.Skipped += int64(len(r.pending))
	clear(r.pending)
	r.stats.PendingBytes = 0
	r.mu.Unlock()
}
