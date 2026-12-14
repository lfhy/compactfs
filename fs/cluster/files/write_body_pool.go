package files

import (
	"errors"
	"io"
)

const maxWriteBodyPoolBuffers = 32

// writeBodyPool bounds reusable compatibility HTTP request memory. A remote
// write body is copied into core's raw state before the request returns, so it
// can be recycled after DataFile.WriteAt without changing ownership or
// durability semantics.
type writeBodyPool struct {
	max     int
	buffers chan []byte
}

func newWriteBodyPool(enabled bool, maxPlans, maxIO int) *writeBodyPool {
	if !enabled || maxPlans <= 0 || maxIO <= 0 {
		return nil
	}
	capacity := maxPlans
	if capacity > maxWriteBodyPoolBuffers {
		capacity = maxWriteBodyPoolBuffers
	}
	return &writeBodyPool{max: maxIO, buffers: make(chan []byte, capacity)}
}

func (p *writeBodyPool) acquire(size int64) ([]byte, error) {
	if p == nil || size < 0 || size > int64(p.max) || int64(int(size)) != size {
		return nil, errors.New("invalid transfer size")
	}
	if size == 0 {
		return []byte{}, nil
	}
	select {
	case body := <-p.buffers:
		if cap(body) >= int(size) {
			return body[:int(size)], nil
		}
	default:
	}
	return make([]byte, int(size)), nil
}

func (p *writeBodyPool) release(body []byte) {
	if p == nil || cap(body) == 0 || cap(body) > p.max {
		return
	}
	body = body[:cap(body)]
	select {
	case p.buffers <- body:
	default:
	}
}

// readExactInto fills a caller-owned transfer buffer and rejects truncation or
// trailing bytes. The write path uses it to avoid allocating a fresh body for
// every 1 MiB FUSE request.
func readExactInto(r io.Reader, data []byte) error {
	if _, err := io.ReadFull(r, data); err != nil {
		return err
	}
	var extra [1]byte
	if n, err := io.ReadFull(r, extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		return errors.New("transfer length mismatch")
	}
	return nil
}
