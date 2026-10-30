package codec

import (
	"context"
	"errors"
	"io"

	"github.com/klauspost/compress/zstd"
)

// Zstd is the pure-Go Zstandard chunk codec. Level is expressed using the
// usual zstd scale: values below 3 select the fastest mode, 3-5 select the
// default mode, 6-9 select better compression, and higher values select the
// best available mode. A zero level selects the fastest mode for write-back
// workloads.
type Zstd struct {
	Level int
}

// NewZstd creates a Zstandard codec. The implementation maps the numeric
// zstd level to the stable encoder modes provided by klauspost/compress, so
// upgrades do not silently depend on its internal level table.
func NewZstd(level int) (*Zstd, error) {
	if level < -5 || level > 22 {
		return nil, errors.New("zstd level must be between -5 and 22")
	}
	return &Zstd{Level: level}, nil
}

func (z *Zstd) Name() string { return "zstd" }

func (z *Zstd) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if z == nil {
		return Stats{}, errors.New("zstd codec is nil")
	}
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	encoder, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(z.Level)),
		zstd.WithEncoderConcurrency(1),
	)
	if err != nil {
		return Stats{}, err
	}
	data := encoder.EncodeAll(raw, nil)
	_ = encoder.Close()
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	n, err := dst.Write(data)
	return Stats{Name: z.Name(), RawSize: int64(len(raw)), StoredSize: int64(n)}, err
}

func (z *Zstd) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if z == nil {
		return errors.New("zstd codec is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	decoder, err := zstd.NewReader(contextReader{ctx: ctx, r: src})
	if err != nil {
		return err
	}
	defer decoder.Close()
	_, err = io.Copy(contextWriter{ctx: ctx, w: dst}, decoder)
	return err
}

var _ Codec = (*Zstd)(nil)
