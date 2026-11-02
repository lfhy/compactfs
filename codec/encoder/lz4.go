package encoder

import (
	"context"
	"io"

	"github.com/pierrec/lz4/v4"
)

// LZ4 encodes standard checksummed independent-block frames without cgo.
type LZ4 struct{}

func (LZ4) Name() string { return "lz4" }
func (l LZ4) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	counted := &countingWriter{dst: contextWriter{ctx: ctx, w: dst}}
	w := lz4.NewWriter(counted)
	if err := w.Apply(lz4.BlockSizeOption(lz4.Block64Kb), lz4.ConcurrencyOption(1), lz4.ChecksumOption(true)); err != nil {
		return Stats{}, err
	}
	if _, err := w.Write(raw); err != nil {
		return Stats{}, err
	}
	if err := w.Close(); err != nil {
		return Stats{}, err
	}
	return Stats{Name: l.Name(), RawSize: int64(len(raw)), StoredSize: counted.n}, nil
}

var _ Encoder = LZ4{}
