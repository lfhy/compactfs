package codec

import (
	"compress/gzip"
	"context"
	"io"

	"github.com/lfhy/compactfs/gzipdecode"
)

// Gzip encodes with the standard library and decodes standard gzip with
// gzipdecode's fixed-block fast path or its general gzip fallback. Both paths
// are pure Go; idle encoding and decoding state is bounded/reused.
type Gzip struct {
	Level   int
	writers chan gzipEncoder
}

type gzipEncoder struct {
	writer *gzip.Writer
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
	writer, err := gzip.NewWriterLevel(dst, g.Level)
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
	return gzipdecode.Copy(ctx, src, dst)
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
