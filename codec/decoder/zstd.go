package decoder

import (
	"context"
	"io"

	"github.com/klauspost/compress/zstd"
)

// Zstd decodes standard Zstandard frames without cgo.
type Zstd struct{}

func (Zstd) Name() string { return "zstd" }

func (Zstd) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r, err := zstd.NewReader(contextReader{ctx: ctx, r: src})
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = io.Copy(contextWriter{ctx: ctx, w: dst}, r)
	return err
}

var _ Decoder = Zstd{}
