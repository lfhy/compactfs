//go:build !linux

package blk

import (
	"context"
	"errors"
)

func Attach(context.Context, AttachConfig) error {
	return errors.New("kernel NBD attach requires Linux")
}
func Detach(string) error { return errors.New("kernel NBD detach requires Linux") }
