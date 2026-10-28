// Package codec defines chunk compression and decompression backends.
package codec

import (
	"context"
	"errors"
	"io"
)

type Stats struct {
	Name       string
	RawSize    int64
	StoredSize int64
}

// Codec compresses one bounded raw chunk and decodes one stored chunk. The
// chunk boundary is deliberate: it gives FUSE random reads a bounded decode
// cost and lets the storage layer deduplicate by raw content hash.
type Codec interface {
	Name() string
	Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error)
	Decode(ctx context.Context, src io.Reader, dst io.Writer) error
}

var ErrUnavailable = errors.New("codec unavailable")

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
