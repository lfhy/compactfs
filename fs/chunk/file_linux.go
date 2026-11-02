//go:build linux

package chunk

import (
	"os"
	"syscall"
)

func fileBytes(source *os.File, size int) ([]byte, func(), error) {
	if size == 0 {
		return nil, func() {}, nil
	}
	data, err := syscall.Mmap(int(source.Fd()), 0, size, syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return copyFileBytes(source, size)
	}
	return data, func() { _ = syscall.Munmap(data) }, nil
}
