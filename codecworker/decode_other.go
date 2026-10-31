//go:build !linux

package codecworker

import (
	"context"
	"io"
	"os"

	"github.com/lfhy/compactfs/codec"
)

func (r *remote) DecodeFile(context.Context, *os.File, int64, io.Writer) error {
	return codec.ErrUnavailable
}
