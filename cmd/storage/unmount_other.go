//go:build !linux

package storage

import (
	"context"
	"errors"
)

func unmountCompactFS(context.Context, string, string) error {
	return errors.New("cpfs umount 当前需要 Linux 和 fusermount3")
}
