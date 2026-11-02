package decoder

import (
	"context"
	"io"

	"github.com/minio/minlz"
)

// MinLZ restores independent checksummed streams from CPU or FPGA encoders.
type MinLZ struct{}

func (MinLZ) Name() string { return "minlz" }

func (MinLZ) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r := minlz.NewReader(contextReader{ctx: ctx, r: src}, minlz.ReaderMaxBlockSize(8<<20))
	_, err := io.Copy(contextWriter{ctx: ctx, w: dst}, r)
	return err
}

var _ Decoder = MinLZ{}
