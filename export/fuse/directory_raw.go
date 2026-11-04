package fuse

import (
	"sync"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
)

// directoryBridge owns only directory replies. go-fuse v2.12.1's bridge can
// discard the unread suffix when a partial READDIR reply is replayed into a
// smaller READDIRPLUS buffer. Its overflow then skips past that suffix. Keep
// the database cursor at the last emitted item instead; LOOKUP and every
// other request still use the upstream bridge and its inode/FORGET tracking.
type directoryBridge struct {
	gofuse.RawFileSystem
	storage *core.FileSystem
	mu      sync.Mutex
	dirs    map[uint64]*rawDirectory
}

type rawDirectory struct {
	mu       sync.Mutex
	nodeID   uint64
	closed   bool
	handle   directoryHandle
	response []gofuse.DirEntry // at most one wire reply, never a whole directory
}

func newDirectoryBridge(raw gofuse.RawFileSystem, storage *core.FileSystem) *directoryBridge {
	return &directoryBridge{RawFileSystem: raw, storage: storage, dirs: make(map[uint64]*rawDirectory)}
}

func (b *directoryBridge) OpenDir(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut) gofuse.Status {
	if status := b.RawFileSystem.OpenDir(cancel, input, out); !status.Ok() {
		return status
	}
	attr := gofuse.AttrOut{}
	status := b.RawFileSystem.GetAttr(cancel, &gofuse.GetAttrIn{InHeader: input.InHeader}, &attr)
	if !status.Ok() {
		b.RawFileSystem.ReleaseDir(&gofuse.ReleaseIn{InHeader: input.InHeader, Fh: out.Fh})
		return status
	}
	entry, err := b.storage.Attr(attr.Ino)
	if err != nil {
		b.RawFileSystem.ReleaseDir(&gofuse.ReleaseIn{InHeader: input.InHeader, Fh: out.Fh})
		return gofuse.Status(core.Errno(err))
	}
	dir := &rawDirectory{nodeID: input.NodeId, handle: directoryHandle{node: &Node{FS: b.storage, Entry: entry}}}
	b.mu.Lock()
	b.dirs[out.Fh] = dir
	b.mu.Unlock()
	return gofuse.OK
}

func (b *directoryBridge) ReleaseDir(input *gofuse.ReleaseIn) {
	b.mu.Lock()
	dir := b.dirs[input.Fh]
	delete(b.dirs, input.Fh)
	b.mu.Unlock()
	if dir != nil {
		dir.mu.Lock()
		dir.closed = true
		dir.response = nil
		dir.handle.Releasedir(&gofuse.Context{}, input.ReleaseFlags)
		dir.mu.Unlock()
	}
	b.RawFileSystem.ReleaseDir(input)
}

func (b *directoryBridge) ReadDir(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	return b.readDirectory(cancel, input, out, false)
}

func (b *directoryBridge) ReadDirPlus(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	return b.readDirectory(cancel, input, out, true)
}

func (b *directoryBridge) readDirectory(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList, plus bool) gofuse.Status {
	b.mu.Lock()
	dir := b.dirs[input.Fh]
	b.mu.Unlock()
	if dir == nil || dir.nodeID != input.NodeId {
		return gofuse.EBADF
	}
	dir.mu.Lock()
	defer dir.mu.Unlock()
	if dir.closed {
		return gofuse.EBADF
	}
	ctx := &gofuse.Context{Caller: input.Caller, Cancel: cancel}
	h := &dir.handle
	if input.Offset != h.offset {
		// A valid cookie in the preceding reply can resume by name, even
		// after the reader consumed only a single item of a large reply.
		for _, e := range dir.response {
			if e.Off == input.Offset {
				h.page, h.position, h.pageStart = nil, 0, input.Offset
				h.offset, h.cursor, h.eof = input.Offset, e.Name, false
				break
			}
		}
	}
	if input.Offset == 0 || input.Offset != h.offset {
		if errno := h.Seekdir(ctx, input.Offset); errno != 0 {
			return gofuse.Status(errno)
		}
	}
	dir.response = dir.response[:0]
	for {
		e, errno := h.Readdirent(ctx)
		if errno != 0 {
			if len(dir.response) == 0 {
				return gofuse.Status(errno)
			}
			return gofuse.OK // retry the failing page in the next request
		}
		if e == nil {
			return gofuse.OK
		}
		var attr *gofuse.EntryOut
		if plus {
			attr = out.AddDirLookupEntry(*e)
		}
		if (plus && attr == nil) || (!plus && !out.AddDirEntry(*e)) {
			// Leave the first item which did not fit in the retained page.
			h.position--
			h.offset--
			return gofuse.OK
		}
		dir.response = append(dir.response, *e)
		if plus {
			// Upstream owns lookup counts, node IDs, child registration and
			// timeouts. A concurrent unlink may produce a zero-nodeid item.
			b.RawFileSystem.Lookup(cancel, &input.InHeader, e.Name, attr)
		}
	}
}
