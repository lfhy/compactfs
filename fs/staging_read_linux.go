//go:build linux

package fs

import (
	"os"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/hanwen/go-fuse/v2/splice"
)

// go-fuse needs room for the response header and an extra page in its pipe.
// A 1 MiB read cannot fit a 1 MiB pipe, so avoid an assured splice failure,
// per-request log message and subsequent Pread. Smaller reads retain their fd
// splice path. Materialize outside the inode lock and preserve short reads.
func prepareStagedRead(result fuse.ReadResult, dest []byte) (fuse.ReadResult, syscall.Errno) {
	cached, ok := result.(*stagedReadResult)
	if !ok || !splice.Resizable() || cached.Size() <= splice.MaxPipeSize()-2*os.Getpagesize() {
		return result, 0
	}
	defer cached.Done()
	data, status := cached.Bytes(dest)
	if !status.Ok() {
		return fuse.ReadResultData(nil), syscall.Errno(status)
	}
	return fuse.ReadResultData(data), 0
}
