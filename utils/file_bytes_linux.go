//go:build linux

package utils

import (
	"os"
	"syscall"
)

// FileBytes borrows size read-only bytes from an immutable file at offset zero,
// preserving its seek offset. Linux uses mmap, with a copied fallback. On
// success the caller must release the view exactly once and stop accessing it.
// The file may be closed/unlinked, but its inode must not be modified/truncated
// while the view is borrowed. The caller must validate the file size first.
func FileBytes(source *os.File, size int) ([]byte, func(), error) {
	if size == 0 {
		return nil, func() {}, nil
	}
	data, err := syscall.Mmap(int(source.Fd()), 0, size, syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return copyFileBytes(source, size)
	}
	return data, func() { _ = syscall.Munmap(data) }, nil
}
