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
	Level   int
	writers chan gzipEncoder
}

type gzipEncoder struct {
	writer *fastgzip.Writer
	level  int
}

func NewGzip(level int) (*Gzip, error) {
	if level == 0 {
		level = gzip.DefaultCompression
	}
	if level < gzip.HuffmanOnly || level > gzip.BestCompression {
		return nil, gzip.ErrHeader
	}
	return &Gzip{Level: level, writers: make(chan gzipEncoder, 4)}, nil
}

func (g *Gzip) Name() string { return "gzip" }

func (g *Gzip) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	counted := &countingWriter{dst: dst}
	encoder, err := g.acquireEncoder(counted)
	if err != nil {
		return Stats{}, err
	}
	defer g.releaseEncoder(encoder)
	writer := encoder.writer
	if _, err := io.Copy(writer, contextReader{ctx: ctx, r: bytesReader(raw)}); err != nil {
		_ = writer.Close()
		return Stats{}, err
	}
	if err := writer.Close(); err != nil {
		return Stats{}, err
	}
	return Stats{Name: g.Name(), RawSize: int64(len(raw)), StoredSize: counted.n}, nil
}

func (g *Gzip) acquireEncoder(dst io.Writer) (gzipEncoder, error) {
	select {
	case encoder := <-g.writers:
		// Level is public and callers may change it between transactions.
		if encoder.level == g.Level {
			encoder.writer.Reset(dst)
			return encoder, nil
		}
	default:
	}
	writer, err := fastgzip.NewWriterLevel(dst, g.Level)
	return gzipEncoder{writer: writer, level: g.Level}, err
}

func (g *Gzip) releaseEncoder(encoder gzipEncoder) {
	// Do not retain the request's output buffer or an earlier write error. The
	// channel bounds idle compressor state; a literal Gzip has a nil channel
	// and safely uses fresh writers instead.
	encoder.writer.Reset(io.Discard)
	select {
	case g.writers <- encoder:
	default:
	}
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
