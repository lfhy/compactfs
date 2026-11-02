// Package decoder implements pure Go chunk decoders independently of storage,
// worker protocols, and the corresponding encoders.
package decoder

import (
	"context"
	"io"
)

// Decoder restores one stored chunk. Its name describes the wire format,
// independently of whether CPU or FPGA hardware originally encoded the chunk.
type Decoder interface {
	Name() string
	Decode(ctx context.Context, src io.Reader, dst io.Writer) error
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
