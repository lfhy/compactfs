package fuse

import (
	"context"
	"syscall"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// directoryHandle retains one bounded page. go-fuse serializes operations on
// each fh, including interrupted-read replay and seeks; no cursor map grows
// with the number of files visited. Offsets are ordinal cookies within this
// traversal. Sequential reads seek by name in the database, while uncommon
// seeks outside the retained page rewind and skip with bounded memory.
type directoryHandle struct {
	node      *Node
	page      []meta.Entry
	pageStart uint64
	offset    uint64
	position  int
	cursor    string
	eof       bool
	reference core.InodeReference
}

func (n *Node) OpendirHandle(ctx context.Context, _ uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	entry, err := n.FS.GetAttr(ctx, n.Entry.Inode)
	if err != nil {
		return nil, 0, core.RequestErrno(ctx, err)
	}
	if entry.Kind != meta.KindDirectory {
		return nil, 0, syscall.ENOTDIR
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, core.RequestErrno(ctx, err)
	}
	var reference core.InodeReference
	if provider, ok := n.FS.(core.InodeRetainer); ok {
		reference, err = provider.RetainInode(ctx, entry.Inode)
		if err != nil {
			return nil, 0, core.RequestErrno(ctx, err)
		}
	}
	return &directoryHandle{node: n, reference: reference}, 0, 0
}

func (h *directoryHandle) Readdirent(ctx context.Context) (*gofuse.DirEntry, syscall.Errno) {
	if err := ctx.Err(); err != nil {
		return nil, core.RequestErrno(ctx, err)
	}
	if h.offset < 2 {
		entry := gofuse.DirEntry{Ino: h.node.Entry.Inode, Name: ".", Mode: syscall.S_IFDIR, Off: h.offset + 1}
		if h.offset == 1 {
			// A directory may have moved after this handle was opened. Resolve
			// its current parent rather than using the adapter's original entry.
			current, err := h.node.FS.GetAttr(ctx, h.node.Entry.Inode)
			if err != nil {
				return nil, core.RequestErrno(ctx, err)
			}
			entry.Name, entry.Ino = "..", current.Parent
			if entry.Ino == 0 {
				entry.Ino = current.Inode
			}
		}
		h.offset++
		return &entry, 0
	}
	if h.position == len(h.page) {
		if h.eof {
			return nil, 0
		}
		page, err := h.node.FS.ReadDirectory(ctx, h.node.Entry.Inode, h.cursor, h.node.FS.DirectoryPageSize())
		if err != nil {
			return nil, core.RequestErrno(ctx, err)
		}
		if len(page) == 0 {
			h.eof = true
			return nil, 0
		}
		h.page, h.position, h.pageStart = page, 0, h.offset
		h.cursor = page[len(page)-1].Name
		h.eof = len(page) < h.node.FS.DirectoryPageSize()
	}
	entry := h.page[h.position]
	h.position++
	h.offset++
	return &gofuse.DirEntry{Ino: entry.Inode, Name: entry.Name, Mode: typeMode(entry), Off: h.offset}, 0
}

func (h *directoryHandle) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	if err := ctx.Err(); err != nil {
		return core.RequestErrno(ctx, err)
	}
	if off == 0 {
		h.page = nil
		h.pageStart = 0
		h.position = 0
		h.offset = 0
		h.cursor = ""
		h.eof = false
		return 0
	}
	if off == h.offset {
		return 0
	}
	if off <= 2 {
		// Cookies 1 and 2 are virtual entries, never database name cursors.
		h.page, h.position, h.pageStart = nil, 0, off
		h.offset, h.cursor, h.eof = off, "", false
		return 0
	}
	if off >= h.pageStart && off-h.pageStart <= uint64(len(h.page)) {
		h.position = int(off - h.pageStart)
		h.offset = off
		return 0
	}
	h.page = nil
	h.pageStart = 0
	h.position = 0
	h.offset = 0
	h.cursor = ""
	h.eof = false
	for h.offset < off {
		entry, status := h.Readdirent(ctx)
		if status != 0 {
			return status
		}
		if entry == nil {
			return syscall.EINVAL
		}
	}
	return 0
}

func (h *directoryHandle) Releasedir(ctx context.Context, _ uint32) {
	if h.reference != nil {
		_ = h.reference.Close(ctx)
		h.reference = nil
	}
	h.page = nil
	h.cursor = ""
	h.eof = true
}

func (h *directoryHandle) Fsyncdir(ctx context.Context, _ uint32) syscall.Errno {
	return core.RequestErrno(ctx, h.node.FS.SyncMetadata(ctx))
}

var _ fusefs.FileReaddirenter = (*directoryHandle)(nil)
var _ fusefs.FileSeekdirer = (*directoryHandle)(nil)
var _ fusefs.FileReleasedirer = (*directoryHandle)(nil)
var _ fusefs.FileFsyncdirer = (*directoryHandle)(nil)
