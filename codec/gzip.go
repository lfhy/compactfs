package codec

import (
	"compress/gzip"
	"context"
	"errors"
	"io"

	fastgzip "github.com/klauspost/compress/gzip"
)

// Gzip encodes and decodes standard gzip with klauspost/compress. Both paths
// are pure Go; levels and the stored wire format follow the standard library.
type Gzip struct {
	Level int
}

func NewGzip(level int) (*Gzip, error) {
	if level == 0 {
		level = gzip.DefaultCompression
	}
	if level < gzip.HuffmanOnly || level > gzip.BestCompression {
		return nil, gzip.ErrHeader
	}
	return &Gzip{Level: level}, nil
}

func (g *Gzip) Name() string { return "gzip" }

func (g *Gzip) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	counted := &countingWriter{dst: dst}
	writer, err := fastgzip.NewWriterLevel(counted, g.Level)
	if err != nil {
		return Stats{}, err
	}
	if _, err := io.Copy(writer, contextReader{ctx: ctx, r: bytesReader(raw)}); err != nil {
		_ = writer.Close()
		return Stats{}, err
	}
	if err := writer.Close(); err != nil {
		return Stats{}, err
	}
	return Stats{Name: g.Name(), RawSize: int64(len(raw)), StoredSize: counted.n}, nil
}

func (g *Gzip) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	reader, err := fastgzip.NewReader(contextReader{ctx: ctx, r: src})
	if err != nil {
		return gzipDecodeError(err)
	}
	defer reader.Close()
	_, err = io.Copy(contextWriter{ctx: ctx, w: dst}, reader)
	return gzipDecodeError(err)
}

// Preserve the standard gzip sentinel errors for library callers.
func gzipDecodeError(err error) error {
	switch {
	case errors.Is(err, fastgzip.ErrHeader):
		return gzip.ErrHeader
	case errors.Is(err, fastgzip.ErrChecksum):
		return gzip.ErrChecksum
	default:
		return err
	}
}

func bytesReader(data []byte) io.Reader { return &sliceReader{data: data} }

type sliceReader struct {
	data []byte
	off  int
}

func (r *sliceReader) Read(p []byte) (int, error) {
	if r.off == len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	return n, nil
}

var _ Codec = (*Gzip)(nil)
