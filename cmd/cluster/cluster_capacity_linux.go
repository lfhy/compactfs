//go:build linux

package clustercli

import (
	"errors"
	"math"
	"syscall"
)

func dataFilesystemCapacity(directory string) (uint64, uint64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(directory, &stat); err != nil {
		return 0, 0, err
	}
	blockSize := stat.Frsize
	if blockSize <= 0 {
		blockSize = stat.Bsize
	}
	if blockSize <= 0 || stat.Blocks > math.MaxUint64/uint64(blockSize) || stat.Bavail > math.MaxUint64/uint64(blockSize) {
		return 0, 0, errors.New("filesystem capacity overflows byte counters")
	}
	capacity := stat.Blocks * uint64(blockSize)
	available := min(stat.Bavail, stat.Blocks) * uint64(blockSize)
	return capacity, available, nil
}
