//go:build !linux

package utils

import "os"

// FileBytes copies size read-only bytes at offset zero without changing the
// file's seek offset. Linux may borrow mapped bytes; callers must keep the
// source inode immutable and release the returned view exactly once.
func FileBytes(source *os.File, size int) ([]byte, func(), error) {
	return copyFileBytes(source, size)
}
