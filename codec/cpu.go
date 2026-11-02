package codec

import (
	"context"
	"errors"
	"io"

	"github.com/lfhy/compactfs/codec/decoder"
	"github.com/lfhy/compactfs/codec/encoder"
)

// Gzip combines the gzip encoder and decoder for chunk-store and worker use.
// Encoder state stays in encoder.Gzip, including Level and its bounded pool.
type Gzip encoder.Gzip

func NewGzip(level int) (*Gzip, error) {
	e, err := encoder.NewGzip(level)
	return (*Gzip)(e), err
}

func (*Gzip) Name() string { return "gzip" }

func (g *Gzip) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	return (*encoder.Gzip)(g).Encode(ctx, raw, dst)
}

func (*Gzip) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	return (decoder.Gzip{}).Decode(ctx, src, dst)
}

// LZ4 combines the standard frame encoder and decoder.
type LZ4 encoder.LZ4

func (LZ4) Name() string { return "lz4" }

func (l LZ4) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	return encoder.LZ4(l).Encode(ctx, raw, dst)
}

func (LZ4) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	return (decoder.LZ4{}).Decode(ctx, src, dst)
}

// Zstd combines the Zstandard encoder and decoder. Level only affects encoding.
type Zstd encoder.Zstd

func NewZstd(level int) (*Zstd, error) {
	e, err := encoder.NewZstd(level)
	return (*Zstd)(e), err
}

func (*Zstd) Name() string { return "zstd" }

func (z *Zstd) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	return (*encoder.Zstd)(z).Encode(ctx, raw, dst)
}

func (z *Zstd) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if z == nil {
		return errors.New("zstd codec is nil")
	}
	return (decoder.Zstd{}).Decode(ctx, src, dst)
}

// MinLZ combines the MinLZ encoder and decoder. Do not copy after first use.
type MinLZ encoder.MinLZ

func NewMinLZ(level int) (*MinLZ, error) {
	e, err := encoder.NewMinLZ(level)
	return (*MinLZ)(e), err
}

func (*MinLZ) Name() string { return "minlz" }

func (m *MinLZ) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	return (*encoder.MinLZ)(m).Encode(ctx, raw, dst)
}

func (m *MinLZ) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if m == nil {
		return errors.New("minlz codec is nil")
	}
	return (decoder.MinLZ{}).Decode(ctx, src, dst)
}

// Raw combines the byte-for-byte encoder and decoder for uncompressed chunks.
type Raw encoder.Raw

func (Raw) Name() string { return "raw" }

func (r Raw) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	return encoder.Raw(r).Encode(ctx, raw, dst)
}

func (Raw) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	return (decoder.Raw{}).Decode(ctx, src, dst)
}

var (
	_ Codec = (*Gzip)(nil)
	_ Codec = LZ4{}
	_ Codec = (*Zstd)(nil)
	_ Codec = (*MinLZ)(nil)
	_ Codec = Raw{}
)
