package fuse

import (
	"sync"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
)

// rawFileSystem adapts metadata replies and records request counts.
// go-fuse v2.12.1's bridge can
// discard the unread suffix when a partial READDIR reply is replayed into a
// smaller READDIRPLUS buffer. Its overflow then skips past that suffix. Keep
// the database cursor at the last emitted item instead; LOOKUP and every
// other request still use the upstream bridge and its inode/FORGET tracking.
type rawFileSystem struct {
	gofuse.RawFileSystem
	storage        core.Access
	recordMetadata func(string)
	mu             sync.Mutex
	dirs           map[uint64]*rawDirectory
}

type rawDirectory struct {
	mu       sync.Mutex
	nodeID   uint64
	closed   bool
	handle   directoryHandle
	response []gofuse.DirEntry // at most one wire reply, never a whole directory
}

func newRawFileSystem(raw gofuse.RawFileSystem, storage core.Access) *rawFileSystem {
	record := func(string) {}
	if observer, ok := storage.(interface{ RecordFuseMetadata(string) }); ok {
		record = observer.RecordFuseMetadata
	}
	return &rawFileSystem{RawFileSystem: raw, storage: storage, recordMetadata: record, dirs: make(map[uint64]*rawDirectory)}
}

func (b *rawFileSystem) OpenDir(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut) gofuse.Status {
	b.recordMetadata("opendir")
	if status := b.RawFileSystem.OpenDir(cancel, input, out); !status.Ok() {
		return status
	}
	attr := gofuse.AttrOut{}
	status := b.RawFileSystem.GetAttr(cancel, &gofuse.GetAttrIn{InHeader: input.InHeader}, &attr)
	if !status.Ok() {
		b.RawFileSystem.ReleaseDir(&gofuse.ReleaseIn{InHeader: input.InHeader, Fh: out.Fh})
		return status
	}
	ctx := &gofuse.Context{Caller: input.Caller, Cancel: cancel}
	entry, err := b.storage.GetAttr(ctx, attr.Ino)
	if err != nil {
		b.RawFileSystem.ReleaseDir(&gofuse.ReleaseIn{InHeader: input.InHeader, Fh: out.Fh})
		return gofuse.Status(core.RequestErrno(ctx, err))
	}
	dir := &rawDirectory{nodeID: input.NodeId, handle: directoryHandle{node: &Node{FS: b.storage, Entry: entry}}}
	b.mu.Lock()
	b.dirs[out.Fh] = dir
	b.mu.Unlock()
	return gofuse.OK
}

func (b *rawFileSystem) ReleaseDir(input *gofuse.ReleaseIn) {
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

func (b *rawFileSystem) ReadDir(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	b.recordMetadata("readdir")
	return b.readDirectory(cancel, input, out, false)
}

func (b *rawFileSystem) ReadDirPlus(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList) gofuse.Status {
	b.recordMetadata("readdirplus")
	return b.readDirectory(cancel, input, out, true)
}

func (b *rawFileSystem) readDirectory(cancel <-chan struct{}, input *gofuse.ReadIn, out *gofuse.DirEntryList, plus bool) gofuse.Status {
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
			if e.Off == input.Offset && e.Off > 2 {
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
		previous := h.offset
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
			// Rewind the first item which did not fit. Virtual dot entries do
			// not belong to page, so decrementing position could make it negative.
			if errno := h.Seekdir(ctx, previous); errno != 0 {
				return gofuse.Status(errno)
			}
			return gofuse.OK
		}
		dir.response = append(dir.response, *e)
		if plus && e.Name != "." && e.Name != ".." {
			// Linux ignores the zero EntryOut for virtual dot entries. They
			// must not acquire lookup references in the upstream inode tree.
			// Upstream owns lookup counts, node IDs, child registration and
			// timeouts. A concurrent unlink may produce a zero-nodeid item.
			b.RawFileSystem.Lookup(cancel, &input.InHeader, e.Name, attr)
		}
	}
}

func (b *rawFileSystem) Lookup(cancel <-chan struct{}, header *gofuse.InHeader, name string, out *gofuse.EntryOut) gofuse.Status {
	b.recordMetadata("lookup")
	return b.RawFileSystem.Lookup(cancel, header, name, out)
}
func (b *rawFileSystem) GetAttr(cancel <-chan struct{}, input *gofuse.GetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	b.recordMetadata("getattr")
	return b.RawFileSystem.GetAttr(cancel, input, out)
}
func (b *rawFileSystem) GetXAttr(cancel <-chan struct{}, header *gofuse.InHeader, attr string, dest []byte) (uint32, gofuse.Status) {
	b.recordMetadata("getxattr")
	// xattrs are not implemented by this export. ENOSYS lets Linux remember
	// that capability for the mount, rather than asking for every file.
	return 0, gofuse.ENOSYS
}

func (b *rawFileSystem) SetXAttr(cancel <-chan struct{}, input *gofuse.SetXAttrIn, attr string, data []byte) gofuse.Status {
	// Do not delegate to the bridge's ENOATTR default: missing data implies an
	// implemented operation and incorrectly passes filesystem capability probes.
	return gofuse.ENOSYS
}

func (b *rawFileSystem) RemoveXAttr(cancel <-chan struct{}, header *gofuse.InHeader, attr string) gofuse.Status {
	return gofuse.ENOSYS
}
