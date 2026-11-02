// Package codec combines encoders and decoders for chunk storage and workers,
// and adapts FPGA scheduling and CPU fallback to the same interface.
package codec

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/lfhy/compactfs/codec/decoder"
	"github.com/lfhy/compactfs/codec/encoder"
)

type Stats = encoder.Stats

// WorkerStatus describes the process serving a remote codec. It is diagnostic
// state only; chunk refs retain their encoding names independently of workers.
type WorkerStatus struct {
	PID                int                `json:"pid"`
	Socket             string             `json:"socket"`
	Version            string             `json:"version"`
	Protocol           int                `json:"protocol"`
	Retries            int64              `json:"retries"`
	LastCodec          string             `json:"last_codec,omitempty"`
	CPUFallbacks       int64              `json:"cpu_fallbacks"`
	Prediction         *PredictionMetrics `json:"prediction,omitempty"`
	FileRequests       int64              `json:"file_requests"`
	FileBytes          int64              `json:"file_bytes"`
	FileFallbacks      int64              `json:"file_fallbacks"`
	FileOutputRequests int64              `json:"file_output_requests"`
	FileOutputBytes    int64              `json:"file_output_bytes"`
	FileDecodeRequests int64              `json:"file_decode_requests"`
	FileDecodeBytes    int64              `json:"file_decode_bytes"`
}

// Codec compresses one bounded read-only raw chunk and decodes one stored chunk. The
// chunk boundary is deliberate: it gives FUSE random reads a bounded decode
// cost and lets the storage layer deduplicate by raw content hash.
type Codec interface {
	encoder.Encoder
	decoder.Decoder
}

// FileEncoder optionally encodes an immutable read-only file without sending
// its entire input through an IPC byte stream. Offset and ownership are kept.
// A raw result may write no bytes and return Name="raw", RawSize=StoredSize=
// file size; callers retain the original bytes and must use that representation.
type FileEncoder interface {
	EncodeFile(ctx context.Context, source *os.File, dst io.Writer) (Stats, error)
}

// FileDecoder optionally decodes an immutable read-only file. The source's
// ownership and offset remain with the caller; rawSize is the exact expected
// output length. No bytes may reach dst before a complete validated result.
// ErrUnavailable requests the ordinary Decode path without consuming src/dst.
type FileDecoder interface {
	DecodeFile(ctx context.Context, source *os.File, rawSize int64, dst io.Writer) error
}

// FileResultEncoder returns a private immutable encoded file. The caller
// closes the result after its storage consumer completes. A raw result has no
// File and refers to the original input. ErrUnavailable requests the normal
// FileEncoder/Codec path without treating capability absence as an error.
type FileResultEncoder interface {
	EncodeFileResult(ctx context.Context, source *os.File) (*FileResult, error)
}

type FileResult struct {
	Stats Stats
	File  *os.File
}

// Close releases the owned temporary file and its name. Backend hard links
// survive this cleanup. It is safe to close a result more than once.
func (r *FileResult) Close() error {
	if r == nil || r.File == nil {
		return nil
	}
	f := r.File
	r.File = nil
	err := f.Close()
	if removeErr := os.Remove(f.Name()); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		err = errors.Join(err, removeErr)
	}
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
