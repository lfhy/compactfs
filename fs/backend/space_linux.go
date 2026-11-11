//go:build linux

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

func (b *Local) StorageSpace(ctx context.Context) ([]Space, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Both identities and counts come from this one open directory. The query
	// owns the descriptor and closes it before returning; no object is opened.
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
	// Blocks/Bfree/Bavail use the fundamental allocation fragment size. Some
	// filesystems report a different preferred I/O size in Bsize.
	if stat.Frsize < 0 || stat.Bsize < 0 {
		return Space{}, fmt.Errorf("invalid backing filesystem block sizes %d/%d", stat.Bsize, stat.Frsize)
	}
	unit := stat.Frsize
	if unit == 0 {
		unit = stat.Bsize
	}
	if unit == 0 {
		return Space{}, fmt.Errorf("invalid backing filesystem zero block size")
	}
	space := Space{
		ID:    fmt.Sprintf("local:%x:%x:%x", uint64(identity.Dev), uint32(stat.Fsid.Val[0]), uint32(stat.Fsid.Val[1])),
		Files: stat.Files, FreeFiles: stat.Ffree,
	}
	var err error
	space.TotalBytes, err = spaceBytes(stat.Blocks, uint64(unit))
	if err != nil {
		return Space{}, err
	}
	space.FreeBytes, err = spaceBytes(stat.Bfree, uint64(unit))
	if err != nil {
		return Space{}, err
	}
	space.AvailableBytes, err = spaceBytes(stat.Bavail, uint64(unit))
	if err != nil {
		return Space{}, err
	}
	if err := space.validate(); err != nil {
		return Space{}, err
	}
	return space, nil
}
