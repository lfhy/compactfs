package core

import (
	"os"
	"sync"
	"sync/atomic"
)

type rawBuffer struct {
	data   []byte
	mapped bool
}

// Retain at most 64 MiB of idle raw memory per filesystem (one chunk if larger).
// Reusing resident pages avoids new mmap/page faults/munmap for every chunk.
// Borrowed memory still belongs to the bounded local writeback queue.
type rawBufferPool struct {
	mu          sync.Mutex
	free        []rawBuffer
	size        int
	limit       int
	closed      bool
	allocations atomic.Int64
	reuses      atomic.Int64
	zeroedBytes atomic.Int64
}

func newRawBufferPool(size int) *rawBufferPool {
	limit := (64 << 20) / size
	if limit == 0 {
		limit = 1
	}
	return &rawBufferPool{size: size, limit: limit}
}

// get returns how many leading bytes are initialized. Reused memory is dirty;
// the staged chunk tracks written ranges and initializes gaps before exposure.
func (p *rawBufferPool) get() ([]byte, bool, int, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, false, 0, os.ErrClosed
	}
	if n := len(p.free); n > 0 {
		buffer := p.free[n-1]
		p.free[n-1] = rawBuffer{}
		p.free = p.free[:n-1]
		p.mu.Unlock()
		p.reuses.Add(1)
		return buffer.data, buffer.mapped, 0, nil
	}
	p.mu.Unlock()
	data, mapped, err := allocateRawChunk(p.size)
	if err == nil {
		p.allocations.Add(1)
	}
	return data, mapped, len(data), err
}

func (p *rawBufferPool) put(data []byte, mapped bool) {
	p.mu.Lock()
	if !p.closed && len(data) == p.size && len(p.free) < p.limit {
		p.free = append(p.free, rawBuffer{data: data, mapped: mapped})
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	releaseRawChunk(data, mapped)
}

func (p *rawBufferPool) retainedBytes() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return int64(len(p.free)) * int64(p.size)
}

func (p *rawBufferPool) close() {
	p.mu.Lock()
	p.closed = true
	free := p.free
	p.free = nil
	p.mu.Unlock()
	for _, buffer := range free {
		releaseRawChunk(buffer.data, buffer.mapped)
	}
}
