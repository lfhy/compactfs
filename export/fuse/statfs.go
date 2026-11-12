package fuse

import (
	"context"
	"errors"
	"syscall"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/core"
)

// Statfs uses shared capacity accounting. Unknown remote/object-store capacity
// stays zero instead of inventing an unlimited disk; real I/O errors propagate.
func (n *Node) Statfs(ctx context.Context, out *gofuse.StatfsOut) syscall.Errno {
	*out = gofuse.StatfsOut{Bsize: 4096, Frsize: 4096, NameLen: 255}
	if err := ctx.Err(); err != nil {
		return core.RequestErrno(ctx, err)
	}
	provider, ok := n.FS.(core.StatFSProvider)
	if !ok {
		return 0
	}
	stats, err := provider.StatFS(ctx)
	if errors.Is(err, backend.ErrNotSupported) {
		return 0
	}
	if err != nil {
		return core.RequestErrno(ctx, err)
	}
	if stats.BlockSize == 0 || stats.AvailableBytes > stats.FreeBytes || stats.FreeBytes > stats.TotalBytes || stats.FreeFiles > stats.Files {
		return syscall.EIO
	}
	unit := uint64(stats.BlockSize)
	// Bsize is the preferred I/O size, not the capacity accounting unit.
	// glibc posix_fallocate emulates unsupported fallocate with one-byte
	// writes spaced by Bsize; reporting one here makes it write every byte.
	out.Frsize = stats.BlockSize
	out.Blocks, out.Bfree, out.Bavail = stats.TotalBytes/unit, stats.FreeBytes/unit, stats.AvailableBytes/unit
	out.Files, out.Ffree = stats.Files, stats.FreeFiles
	return 0
}

var _ fusefs.NodeStatfser = (*Node)(nil)
