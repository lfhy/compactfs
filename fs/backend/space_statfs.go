//go:build linux || darwin

package backend

import (
	"context"
	"fmt"
	"math"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func spaceBytes(blocks, blockSize uint64) (uint64, error) {
	if blockSize == 0 || blocks > math.MaxUint64/blockSize {
		return 0, fmt.Errorf("backing filesystem size: %w", syscall.EOVERFLOW)
	}
	return blocks * blockSize, nil
}

// StorageSpace 在同一个目录描述符上取得设备标识和空间，避免路径替换造成两次采样不一致。
func (b *Local) StorageSpace(ctx context.Context) ([]Space, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	directory, err := os.Open(b.Root)
	if err != nil {
		return nil, err
	}
	defer directory.Close()
	var identity unix.Stat_t
	if err := unix.Fstat(int(directory.Fd()), &identity); err != nil {
		return nil, err
	}
	if identity.Mode&unix.S_IFMT != unix.S_IFDIR {
		return nil, syscall.ENOTDIR
	}
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(directory.Fd()), &stat); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	space, err := localSpaceFromStat(identity, stat)
	if err != nil {
		return nil, err
	}
	return []Space{space}, nil
}

func localSpaceFromStat(identity unix.Stat_t, stat unix.Statfs_t) (Space, error) {
	// 两个平台的容量计数均以分配块计量，但 statfs 选择块大小的字段不同。
	unit, err := localAllocationUnit(stat)
	if err != nil {
		return Space{}, err
	}
	space := Space{
		ID:    fmt.Sprintf("local:%x:%x:%x", uint64(identity.Dev), uint32(stat.Fsid.Val[0]), uint32(stat.Fsid.Val[1])),
		Files: stat.Files, FreeFiles: stat.Ffree,
	}
	space.TotalBytes, err = spaceBytes(stat.Blocks, unit)
	if err != nil {
		return Space{}, err
	}
	space.FreeBytes, err = spaceBytes(stat.Bfree, unit)
	if err != nil {
		return Space{}, err
	}
	space.AvailableBytes, err = spaceBytes(stat.Bavail, unit)
	if err != nil {
		return Space{}, err
	}
	if err := space.validate(); err != nil {
		return Space{}, err
	}
	return space, nil
}
