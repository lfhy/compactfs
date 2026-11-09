package cluster

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
)

type limiter struct {
	admitted chan struct{}
	active   chan struct{}
	queued   atomic.Int64
}

func newLimiter(concurrency, queue int) (*limiter, error) {
	if concurrency == 0 {
		concurrency = 4
	}
	if concurrency < 1 || concurrency > 256 || queue < 0 || queue > 4096 {
		return nil, ErrInvalid
	}
	return &limiter{admitted: make(chan struct{}, concurrency+queue), active: make(chan struct{}, concurrency)}, nil
}
func (l *limiter) acquire(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case l.admitted <- struct{}{}:
	default:
		return nil, ErrBusy
	}
	l.queued.Add(1)
	select {
	case l.active <- struct{}{}:
		l.queued.Add(-1)
		return func() { <-l.active; <-l.admitted }, nil
	case <-ctx.Done():
		l.queued.Add(-1)
		<-l.admitted
		return nil, ctx.Err()
	}
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

type boundedBuffer struct {
	buffer bytes.Buffer
	limit  int64
}

type boundedBufferPool struct {
	buffers chan *boundedBuffer
}

func newBoundedBufferPool(concurrency int) *boundedBufferPool {
	if concurrency < 1 {
		concurrency = 1
	}
	if concurrency > 8 {
		concurrency = 8
	}
	return &boundedBufferPool{buffers: make(chan *boundedBuffer, concurrency)}
}
func (p *boundedBufferPool) get() *boundedBuffer {
	if p == nil {
		return new(boundedBuffer)
	}
	select {
	case b := <-p.buffers:
		return b
	default:
		return new(boundedBuffer)
	}
}
func (p *boundedBufferPool) put(b *boundedBuffer) {
	if p == nil || b == nil || b.buffer.Cap() > 16<<20 {
		return
	}
	b.buffer.Reset()
	b.limit = 0
	select {
	case p.buffers <- b:
	default:
	}
}

var errOutputLimit = errors.New("compression output exceeds raw size")

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if int64(b.Len())+int64(len(p)) > b.limit {
		return 0, errOutputLimit
	}
	return b.buffer.Write(p)
}
func (b *boundedBuffer) Len() int      { return b.buffer.Len() }
func (b *boundedBuffer) Bytes() []byte { return b.buffer.Bytes() }
func readExact(ctx context.Context, r io.Reader, size int64) ([]byte, error) {
	b := make([]byte, int(size))
	if err := readExactInto(ctx, r, b); err != nil {
		return nil, err
	}
	return b, nil
}
func readExactInto(ctx context.Context, r io.Reader, b []byte) error {
	if _, err := io.ReadFull(contextReader{ctx, r}, b); err != nil {
		return err
	}
	var extra [1]byte
	if n, err := io.ReadFull(contextReader{ctx, r}, extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return ErrIntegrity
	}
	return nil
}

// chunkBufferPool reuses bounded request buffers while keeping retained memory
// predictable. Large chunks still allocate on demand rather than retaining a
// process-wide 1 GiB buffer for an occasional request.
type chunkBufferPool struct {
	size    int
	buffers chan []byte
}

func newChunkBufferPool(maxChunk int64, concurrency int) *chunkBufferPool {
	if maxChunk <= 0 || concurrency <= 0 {
		return nil
	}
	size := maxChunk
	if size > 8<<20 {
		size = 8 << 20
	}
	if concurrency > 16 {
		concurrency = 16
	}
	return &chunkBufferPool{size: int(size), buffers: make(chan []byte, concurrency)}
}
func (p *chunkBufferPool) get(size int64) []byte {
	if p == nil || size <= 0 || size > int64(p.size) {
		return make([]byte, int(size))
	}
	select {
	case b := <-p.buffers:
		return b[:int(size)]
	default:
		return make([]byte, int(size), p.size)
	}
}
func (p *chunkBufferPool) put(b []byte) {
	if p == nil || cap(b) != p.size {
		return
	}
	select {
	case p.buffers <- b[:cap(b)]:
	default:
	}
}
