// Package encoder implements pure Go chunk encoders independently of storage,
// worker protocols, and the corresponding decoders.
package encoder

import (
	"context"
	"io"
)

// Stats describes the representation written by an encoder.
type Stats struct {
	Name       string
	RawSize    int64
	StoredSize int64
}

// Encoder compresses one bounded, read-only chunk.
type Encoder interface {
	Name() string
	Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error)
}

type countingWriter struct {
	dst io.Writer
	n   int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	w.n += int64(n)
	return n, err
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

type contextWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w contextWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.w.Write(p)
}
