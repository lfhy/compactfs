//go:build linux

package fuse

import (
	"os"
	"syscall"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/hanwen/go-fuse/v2/splice"
)

// go-fuse needs room for the response header and an extra page in its pipe.
// A 1 MiB read cannot fit a 1 MiB pipe, so avoid an assured splice failure,
// per-request log message and subsequent Pread. Smaller cached reads retain
// their fd splice path. Byte replies use a vector, because go-fuse attempts
// splice even for ReadResultData. Materialize outside the inode lock.
func prepareReadResult(result gofuse.ReadResult, dest []byte) (gofuse.ReadResult, syscall.Errno) {
	cached, ok := result.(*fileReadResult)
	if ok && (!splice.Resizable() || cached.Size() <= splice.MaxPipeSize()-2*os.Getpagesize()) {
		return result, 0
	}
	defer result.Done()
	data, status := result.Bytes(dest)
	if !status.Ok() {
		return gofuse.ReadResultData(nil), syscall.Errno(status)
	}
	return gofuse.ReadResultVector([][]byte{data}), 0
}
