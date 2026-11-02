//go:build linux

package core

import "syscall"

func allocateRawChunk(size int) ([]byte, bool, error) {
	data, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

func releaseRawChunk(data []byte, mapped bool) {
	if mapped && len(data) != 0 {
		_ = syscall.Munmap(data)
	}
}
