//go:build linux

package writer

import (
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

const rawDirectAlignment = 4096

// writeRawTemp uses O_DIRECT only when the caller owns a page-aligned full
// block. Raw writeback buffers are mmap-backed on Linux, while arbitrary
// callers (including short final chunks) retain the portable buffered path.
// The returned file is positioned after the complete write and still needs the
// normal data sync, close, rename and parent-directory sync sequence.
func writeRawTemp(dir string, data []byte) (*os.File, error) {
	tmp, err := os.CreateTemp(dir, ".raw-")
	if err != nil {
		return nil, err
	}
	path := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(path)
	}
	if !rawDirectAligned(data) {
		if _, err := tmp.Write(data); err != nil {
			cleanup()
			return nil, err
		}
		return tmp, nil
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(path)
		return nil, err
	}
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_DIRECT|unix.O_TRUNC, 0o600)
	if err == nil {
		direct := os.NewFile(uintptr(fd), path)
		if n, writeErr := direct.Write(data); writeErr == nil && n == len(data) {
			return direct, nil
		}
		_ = direct.Close()
	}
	// O_DIRECT is an optimization, not a prerequisite for raw acceptance. A
	// filesystem that rejects it, or a late alignment error, falls back to the
	// original buffered write without changing the durability sequence.
	tmp, err = os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		_ = os.Remove(path)
		return nil, err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return nil, err
	}
	return tmp, nil
}

func rawDirectAligned(data []byte) bool {
	if len(data) == 0 || len(data)%rawDirectAlignment != 0 {
		return false
	}
	return uintptr(unsafe.Pointer(&data[0]))%rawDirectAlignment == 0
}
