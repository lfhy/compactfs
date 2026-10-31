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

// WorkerStatus describes the process serving a remote codec. It is diagnostic
// state only; chunk refs retain their encoding names independently of workers.
type WorkerStatus struct {
	PID          int                `json:"pid"`
	Socket       string             `json:"socket"`
	Version      string             `json:"version"`
	Protocol     int                `json:"protocol"`
	Retries      int64              `json:"retries"`
	LastCodec    string             `json:"last_codec,omitempty"`
	CPUFallbacks int64              `json:"cpu_fallbacks"`
	Prediction   *PredictionMetrics `json:"prediction,omitempty"`
}

// Codec compresses one bounded read-only raw chunk and decodes one stored chunk. The
// chunk boundary is deliberate: it gives FUSE random reads a bounded decode
// cost and lets the storage layer deduplicate by raw content hash.
type Codec interface {
	Name() string
	Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error)
	Decode(ctx context.Context, src io.Reader, dst io.Writer) error
}

// Raw stores and restores an uncompressed chunk byte-for-byte. Select it to
// disable compression, prediction, and encoding buffers in a chunk Store.
// Stores also use this representation when compression would expand the input.
type Raw struct{}

func (Raw) Name() string { return "raw" }

func (Raw) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	n, err := dst.Write(raw)
	return Stats{Name: "raw", RawSize: int64(len(raw)), StoredSize: int64(n)}, err
}

func (Raw) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := io.Copy(dst, src)
	return err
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
