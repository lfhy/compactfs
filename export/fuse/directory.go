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
}

func (n *Node) OpendirHandle(ctx context.Context, _ uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	entry, err := n.FS.Attr(n.Entry.Inode)
	if err != nil {
		return nil, 0, core.Errno(err)
	}
	if entry.Kind != meta.KindDirectory {
		return nil, 0, syscall.ENOTDIR
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, core.Errno(err)
	}
	return &directoryHandle{node: n}, 0, 0
}

func (h *directoryHandle) Readdirent(ctx context.Context) (*gofuse.DirEntry, syscall.Errno) {
	if err := ctx.Err(); err != nil {
		return nil, core.Errno(err)
	}
	if h.position == len(h.page) {
		if h.eof {
			return nil, 0
		}
		page, err := h.node.FS.Namespace().ReadDirPage(ctx, h.node.Entry.Inode, h.cursor, h.node.FS.DirectoryPageSize())
		if err != nil {
			return nil, core.Errno(err)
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
		return core.Errno(err)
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

func (h *directoryHandle) Releasedir(context.Context, uint32) {
	h.page = nil
	h.cursor = ""
	h.eof = true
}

func (h *directoryHandle) Fsyncdir(ctx context.Context, _ uint32) syscall.Errno {
	if syncer, ok := h.node.FS.Namespace().Store().Engine.(meta.Syncer); ok {
		return core.Errno(syncer.Sync(ctx))
	}
	return core.Errno(ctx.Err())
}

var _ fusefs.FileReaddirenter = (*directoryHandle)(nil)
var _ fusefs.FileSeekdirer = (*directoryHandle)(nil)
var _ fusefs.FileReleasedirer = (*directoryHandle)(nil)
var _ fusefs.FileFsyncdirer = (*directoryHandle)(nil)
