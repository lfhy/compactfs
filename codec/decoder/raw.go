package decoder

import (
	"context"
	"io"
)

// Raw copies an uncompressed chunk byte-for-byte.
type Raw struct{}

func (Raw) Name() string { return "raw" }

func (Raw) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := io.Copy(dst, src)
	return err
}

var _ Decoder = Raw{}
