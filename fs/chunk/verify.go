package chunk

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/lfhy/compactfs/codec"
)

// DecodeVerified verifies a complete bounded immutable representation before
// exposing raw bytes. The writer rejects expansion beyond the claimed size.
func DecodeVerified(ctx context.Context, ref Ref, encoded []byte) ([]byte, error) {
	if ref.RawSize < 0 || ref.RawSize > 1<<30 || int64(len(encoded)) != ref.StoredSize {
		return nil, errors.New("invalid encoded reference size")
	}
	if IsRawCodec(ref.Codec) {
		if int64(len(encoded)) != ref.RawSize || Hash(encoded) != ref.Hash {
			return nil, errors.New("raw content mismatch")
		}
		return encoded, nil
	}
	c, err := CPUCodec(ref.Codec)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	w := &boundedRawWriter{ctx: ctx, w: &out, remaining: ref.RawSize}
	if err := c.Decode(ctx, bytes.NewReader(encoded), w); err != nil {
		return nil, err
	}
	if int64(out.Len()) != ref.RawSize || Hash(out.Bytes()) != ref.Hash {
		return nil, errors.New("decoded content mismatch")
	}
	return out.Bytes(), nil
}
func CPUCodec(name string) (codec.Codec, error) {
	name, ok := CanonicalCodec(name)
	if !ok {
		return nil, ErrUnknownCodec
	}
	switch name {
	case "raw":
		return codec.Raw{}, nil
	case "gzip":
		return codec.NewGzip(1)
	case "lz4":
		return codec.LZ4{}, nil
	case "zstd":
		return codec.NewZstd(1)
	case "minlz":
		return codec.NewMinLZ(1)
	}
	return nil, ErrUnknownCodec
}

type boundedRawWriter struct {
	ctx       context.Context
	w         io.Writer
	remaining int64
}

func (w *boundedRawWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(p)) > w.remaining {
		return 0, errors.New("decoded content exceeds raw size")
	}
	n, err := w.w.Write(p)
	w.remaining -= int64(n)
	return n, err
}
