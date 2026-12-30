//go:build darwin

package backend

import (
	"errors"

	"golang.org/x/sys/unix"
)

// Darwin 的空间计数使用 Bsize 表示的分配块，Iosize 仅表示首选传输长度。
func localAllocationUnit(stat unix.Statfs_t) (uint64, error) {
	if stat.Bsize == 0 {
		return 0, errors.New("invalid backing filesystem zero block size")
	}
	return uint64(stat.Bsize), nil
}
