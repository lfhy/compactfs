package encoder

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/minio/minlz"
)

// MinLZ encodes independent, checksummed streams without cgo.
// A zero Level selects Fastest; -1, 1, 2 and 3 are the official levels.
// Level may change between calls, but must not change during concurrent calls.
// Do not copy a MinLZ after its first use.
type MinLZ struct {
	Level   int
	once    sync.Once
	writers chan minlzEncoder
}

type minlzEncoder struct {
	writer *minlz.Writer
	level  int
}

func NewMinLZ(level int) (*MinLZ, error) {
	if level < -1 || level > 3 {
		return nil, errors.New("minlz level must be -1, 0 (fastest), 1, 2 or 3")
	}
	return &MinLZ{Level: level}, nil
}

func (*MinLZ) Name() string { return "minlz" }

func (m *MinLZ) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if m == nil {
		return Stats{}, errors.New("minlz codec is nil")
	}
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	level := m.Level
	if level == 0 {
		level = minlz.LevelFastest
	}
	if level < -1 || level > 3 {
		return Stats{}, errors.New("invalid minlz level")
	}
	counted := &countingWriter{dst: contextWriter{ctx: ctx, w: dst}}
	encoder := m.acquireEncoder(level, counted)
	defer m.releaseEncoder(encoder)
	w := encoder.writer
	if _, err := w.Write(raw); err != nil {
		_ = w.Close()
		return Stats{}, err
	}
	if err := w.Close(); err != nil {
		return Stats{}, err
	}
	return Stats{Name: m.Name(), RawSize: int64(len(raw)), StoredSize: counted.n}, nil
}

func (m *MinLZ) acquireEncoder(level int, dst io.Writer) minlzEncoder {
	// Literal MinLZ values use the same bounded cache as NewMinLZ values.
	m.once.Do(func() { m.writers = make(chan minlzEncoder, 4) })
	select {
	case encoder := <-m.writers:
		if encoder.level == level {
			encoder.writer.Reset(dst)
			return encoder
		}
	default:
	}
	return minlzEncoder{writer: minlz.NewWriter(dst, minlz.WriterConcurrency(1), minlz.WriterBlockSize(1<<20), minlz.WriterLevel(level)), level: level}
}

func (m *MinLZ) releaseEncoder(encoder minlzEncoder) {
	// Clear sticky errors and release the request writer and its context while
	// retaining at most four idle input/output buffers for the next chunks.
	encoder.writer.Reset(io.Discard)
	select {
	case m.writers <- encoder:
	default:
	}
}

var _ Encoder = (*MinLZ)(nil)
