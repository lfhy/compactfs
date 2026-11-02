package encoder

import (
	"context"
	"io"
)

// Raw writes an uncompressed chunk byte-for-byte.
type Raw struct{}

func (Raw) Name() string { return "raw" }

func (Raw) Encode(ctx context.Context, raw []byte, dst io.Writer) (Stats, error) {
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	n, err := dst.Write(raw)
	return Stats{Name: "raw", RawSize: int64(len(raw)), StoredSize: int64(n)}, err
}

var _ Encoder = Raw{}
