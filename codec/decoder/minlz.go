package decoder

import (
	"context"
	"io"
	"runtime"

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
	w := contextWriter{ctx: ctx, w: dst}
	// Reader.WriteTo unconditionally requests runtime.NumCPU workers. With a
	// one-CPU affinity that becomes DecodeConcurrent(1), which calls io.CopyBuffer
	// and selects this same Reader.WriteTo again, overflowing the stack. Keep the
	// parallel fast path bounded and use a Read-only wrapper at one CPU.
	parallelism := min(runtime.GOMAXPROCS(0), 8)
	if parallelism > 1 {
		_, err := r.DecodeConcurrent(w, parallelism)
		return err
	}
	_, err := io.CopyBuffer(w, struct{ io.Reader }{r}, make([]byte, 128<<10))
	return err
}

var _ Decoder = MinLZ{}
