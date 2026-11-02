package decoder

import (
	"context"
	"io"

	"github.com/pierrec/lz4/v4"
)

// LZ4 accepts standard independent-block frames, including the FPGA profile's
// checksummed frames and uncompressed-block fallback.
type LZ4 struct{}

func (LZ4) Name() string { return "lz4" }

func (LZ4) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := io.Copy(contextWriter{ctx: ctx, w: dst}, lz4.NewReader(contextReader{ctx: ctx, r: src}))
	return err
}

var _ Decoder = LZ4{}
