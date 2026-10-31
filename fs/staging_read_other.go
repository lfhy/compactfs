//go:build !linux

package fs

import (
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"
)

func prepareStagedRead(result fuse.ReadResult, _ []byte) (fuse.ReadResult, syscall.Errno) {
	return result, 0
}
