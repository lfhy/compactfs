//go:build linux

package backend

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// Linux 优先使用分片大小，缺少该字段的文件系统回退到块大小。
func localAllocationUnit(stat unix.Statfs_t) (uint64, error) {
	if stat.Frsize < 0 || stat.Bsize < 0 {
		return 0, fmt.Errorf("invalid backing filesystem block sizes %d/%d", stat.Bsize, stat.Frsize)
	}
	unit := stat.Frsize
	if unit == 0 {
		unit = stat.Bsize
	}
	if unit == 0 {
		return 0, fmt.Errorf("invalid backing filesystem zero block size")
	}
	return uint64(unit), nil
}
