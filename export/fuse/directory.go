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
// traversal. Sequential reads seek by name in the metadata view, while uncommon
// seeks outside the retained page rewind and skip with bounded memory.
type directoryHandle struct {
	node       *Node
	page       []meta.Entry
	names      []meta.DirectoryItem
	pageCursor string
	namesOnly  bool
	pageStart  uint64
	offset     uint64
	position   int
	cursor     string
	eof        bool
	reference  core.InodeReference
	// current is reused by Readdirent. Callers must consume the returned
	// entry before requesting the next one. raw.readDirectory copies each
	// entry into its response and wire buffer before advancing.
	current          gofuse.DirEntry
	currentMeta      meta.Entry
	currentMetaValid bool
}

func (h *directoryHandle) pageLen() int {
	return len(h.page) + len(h.names)
}

func (h *directoryHandle) pageName(position int) string {
	if h.names != nil {
		return h.names[position].Name
	}
	return h.page[position].Name
}

// Switching wire formats preserves the last consumed name, not the cursor at
// the end of a prefetched page. Only one representation is retained at a time.
func (h *directoryHandle) setNamesOnly(namesOnly bool) {
	if h.namesOnly == namesOnly {
		return
	}
	if h.pageLen() != 0 {
		if h.position != 0 {
			h.cursor = h.pageName(h.position - 1)
		} else {
			h.cursor = h.pageCursor
		}
	}
	h.page, h.names = nil, nil
	h.position, h.pageStart = 0, h.offset
	h.eof = false
	h.namesOnly = namesOnly
	h.currentMeta = meta.Entry{}
	h.currentMetaValid = false
}

// refreshRemotePage discards an unread suffix before a new wire request.
// A remote page has no cross-client invalidation attached to this handle: an
// otherwise idle reader could retain old names and attributes indefinitely.
// Resume after the last emitted name, preserving the caller's ordinal cookie.
// After a non-final page is consumed, the next read fetches another page. A
// consumed final page can retain EOF; rewinding or reopening starts a new traversal.
func (h *directoryHandle) refreshRemotePage() {
	if !h.node.FS.IsRemote() || h.position >= h.pageLen() {
		return
	}
	cursor := h.pageCursor
	if h.position > 0 {
		cursor = h.pageName(h.position - 1)
	}
	h.page, h.names = nil, nil
	h.position, h.pageStart = 0, h.offset
	h.pageCursor, h.cursor = cursor, cursor
	h.eof = false
	h.currentMeta = meta.Entry{}
	h.currentMetaValid = false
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
		h.currentMeta = meta.Entry{}
		h.currentMetaValid = false
		h.current = gofuse.DirEntry{Ino: h.node.Entry.Inode, Name: ".", Mode: syscall.S_IFDIR, Off: h.offset + 1}
		if h.offset == 1 {
			// A directory may have moved after this handle was opened. Resolve
			// its current parent rather than using the adapter's original entry.
			current, err := h.node.FS.GetAttr(ctx, h.node.Entry.Inode)
			if err != nil {
				return nil, core.RequestErrno(ctx, err)
			}
			h.current.Name, h.current.Ino = "..", current.Parent
			if h.current.Ino == 0 {
				h.current.Ino = current.Inode
			}
		}
		h.offset++
		return &h.current, 0
	}
	if h.position == h.pageLen() {
		if h.eof {
			return nil, 0
		}
		before := h.cursor
		var err error
		var page []meta.Entry
		var names []meta.DirectoryItem
		reusedPage := false
		if h.namesOnly {
			if provider, ok := h.node.FS.(core.DirectoryNamesProvider); ok {
				names, err = provider.ReadDirectoryNames(ctx, h.node.Entry.Inode, h.cursor, h.node.FS.DirectoryPageSize())
			} else {
				page, err = h.node.FS.ReadDirectory(ctx, h.node.Entry.Inode, h.cursor, h.node.FS.DirectoryPageSize())
			}
		} else {
			if provider, ok := h.node.FS.(core.DirectoryPageReuseProvider); ok {
				reusedPage = true
				page, err = provider.ReadDirectoryPageInto(ctx, h.node.Entry.Inode, h.cursor, h.node.FS.DirectoryPageSize(), h.page[:0])
			} else {
				page, err = h.node.FS.ReadDirectory(ctx, h.node.Entry.Inode, h.cursor, h.node.FS.DirectoryPageSize())
			}
		}
		if err != nil {
			if reusedPage {
				// The provider may have written into the old page before it
				// observed cancellation or an index error. Keep its capacity for
				// retry, but invalidate the old range so Seekdir cannot consume
				// partially overwritten entries.
				h.page = h.page[:0]
				h.pageStart, h.position = h.offset, 0
				h.pageCursor, h.currentMetaValid = h.cursor, false
				h.eof = false
			}
			return nil, core.RequestErrno(ctx, err)
		}
		h.page, h.names = page, names
		h.position, h.pageStart, h.pageCursor = 0, h.offset, before
		if h.pageLen() == 0 {
			h.eof = true
			return nil, 0
		}
		h.cursor = h.pageName(h.pageLen() - 1)
		h.eof = h.pageLen() < h.node.FS.DirectoryPageSize()
	}
	var inode uint64
	var name string
	var kind meta.Kind
	if h.names != nil {
		entry := h.names[h.position]
		inode, name, kind = entry.Inode, entry.Name, entry.Kind
		h.currentMeta = meta.Entry{}
		h.currentMetaValid = false
	} else {
		entry := h.page[h.position]
		inode, name, kind = entry.Inode, entry.Name, entry.Kind
		h.currentMeta = entry
		h.currentMetaValid = true
	}
	h.position++
	h.offset++
	h.current = gofuse.DirEntry{Ino: inode, Name: name, Mode: typeMode(meta.Entry{Kind: kind}), Off: h.offset}
	return &h.current, 0
}

func (h *directoryHandle) currentEntry() (meta.Entry, bool) {
	if !h.currentMetaValid {
		return meta.Entry{}, false
	}
	return h.currentMeta, true
}

// currentEntryRef exposes the metadata for the item most recently returned by
// Readdirent without copying the complete Entry value.  The pointer is valid
// only until the next Readdirent, Seekdir, or mode switch on this handle; raw
// READDIRPLUS consumes it while the directory handle is locked.
func (h *directoryHandle) currentEntryRef() (*meta.Entry, bool) {
	if !h.currentMetaValid {
		return nil, false
	}
	return &h.currentMeta, true
}

func (h *directoryHandle) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	if err := ctx.Err(); err != nil {
		return core.RequestErrno(ctx, err)
	}
	if off == 0 {
		h.page = nil
		h.names = nil
		h.pageCursor = ""
		h.pageStart = 0
		h.position = 0
		h.offset = 0
		h.cursor = ""
		h.eof = false
		h.currentMeta = meta.Entry{}
		h.currentMetaValid = false
		return 0
	}
	if off == h.offset {
		return 0
	}
	if off <= 2 {
		// Cookies 1 and 2 are virtual entries, never database name cursors.
		h.page, h.position, h.pageStart = nil, 0, off
		h.names, h.pageCursor = nil, ""
		h.offset, h.cursor, h.eof = off, "", false
		return 0
	}
	if off >= h.pageStart && off-h.pageStart <= uint64(h.pageLen()) {
		h.position = int(off - h.pageStart)
		h.offset = off
		return 0
	}
	h.page = nil
	h.names = nil
	h.pageCursor = ""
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
	h.names = nil
	h.pageCursor = ""
	h.cursor = ""
	h.eof = true
	h.currentMeta = meta.Entry{}
	h.currentMetaValid = false
}

func (h *directoryHandle) Fsyncdir(ctx context.Context, _ uint32) syscall.Errno {
	return core.RequestErrno(ctx, h.node.FS.SyncMetadata(ctx))
}

var _ fusefs.FileReaddirenter = (*directoryHandle)(nil)
var _ fusefs.FileSeekdirer = (*directoryHandle)(nil)
var _ fusefs.FileReleasedirer = (*directoryHandle)(nil)
var _ fusefs.FileFsyncdirer = (*directoryHandle)(nil)
