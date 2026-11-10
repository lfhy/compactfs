//go:build !linux

package storage

import (
	"context"
	"errors"

	"github.com/lfhy/compactfs/export/blk"
)

func startBlockDevice(context.Context, blk.AttachConfig, int64) (*blockDevice, error) {
	return nil, errors.New("--device requires Linux NBD")
}
