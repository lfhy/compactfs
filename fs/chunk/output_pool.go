package chunk

import (
	"bytes"
	"sync"
)

const encodedPoolBytes = 64 << 20
const encodedPoolBuffers = 16

type encodedBufferPool struct {
	mu    sync.Mutex
	free  []*bytes.Buffer
	bytes int64
}

func (s *Store) getEncodedBuffer() *bytes.Buffer {
	p := &s.encodedBuffers
	p.mu.Lock()
	if n := len(p.free); n > 0 {
		buffer := p.free[n-1]
		p.free[n-1] = nil
		p.free = p.free[:n-1]
		p.bytes -= int64(buffer.Cap())
		s.metrics.encodeBufferPoolBytes.Store(p.bytes)
		p.mu.Unlock()
		s.metrics.encodeBufferReuses.Add(1)
		return buffer
	}
	p.mu.Unlock()
	s.metrics.encodeBufferAllocations.Add(1)
	return new(bytes.Buffer)
}

// Return buffers only after cache/backend consumers finish. Idle retention is
// capped independently of caller concurrency; oversized buffers are discarded.
func (s *Store) putEncodedBuffer(buffer *bytes.Buffer) {
	buffer.Reset()
	p := &s.encodedBuffers
	p.mu.Lock()
	defer p.mu.Unlock()
	capacity := int64(buffer.Cap())
	if len(p.free) >= encodedPoolBuffers || p.bytes+capacity > encodedPoolBytes {
		return
	}
	p.free = append(p.free, buffer)
	p.bytes += capacity
	s.metrics.encodeBufferPoolBytes.Store(p.bytes)
}
