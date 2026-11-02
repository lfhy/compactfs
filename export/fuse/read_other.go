//go:build !linux

package fuse

import (
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
)

func prepareReadResult(result gofuse.ReadResult, _ []byte) (gofuse.ReadResult, syscall.Errno) {
	return result, 0
}
