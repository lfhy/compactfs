//go:build !linux

package cmd

import (
	"context"
	"errors"

	"github.com/lfhy/compactfs/block/nbd"
)

func startBlockDevice(context.Context, nbd.AttachConfig, int64) (*blockDevice, error) {
	return nil, errors.New("--device requires Linux NBD")
}
