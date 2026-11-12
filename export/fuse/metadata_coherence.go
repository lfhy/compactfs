package fuse

import (
	"sync"
	"syscall"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
)

// A negative-offset invalidation advances Linux's attribute version without
// evicting data pages or acquiring the parent directory inode lock. It fences
// replies fetched before a mutation. Replies overlapping a mutation get no
// attribute lease, including snapshots taken after the fence but before commit.
// No lock here is held while notifying, querying storage, or doing disk I/O.
type exclusiveMetadataCache struct {
	mu                   sync.Mutex
	epoch                uint64
	active               uint64
	notify               func(uint64, int64, int64) gofuse.Status
	cacheDirectories     bool // immutable after Init, before requests are served
	setAttrFailureAtomic bool // immutable; only the concrete local core is proven
}

func newExclusiveMetadataCache(storage core.Access) *exclusiveMetadataCache {
	// An interface could be inherited by a wrapper which overrides SetAttr.
	// Unknown implementations keep the explicit attribute notification.
	_, actualCore := storage.(*core.FileSystem)
	return &exclusiveMetadataCache{setAttrFailureAtomic: actualCore}
}

type metadataReplyStamp struct {
	epoch  uint64
	active bool
}

func (c *exclusiveMetadataCache) replyStamp() metadataReplyStamp {
	if c == nil {
		return metadataReplyStamp{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return metadataReplyStamp{c.epoch, c.active != 0}
}
func (c *exclusiveMetadataCache) validReply(s metadataReplyStamp) bool {
	if c == nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return !s.active && c.active == 0 && c.epoch == s.epoch
}
func (c *exclusiveMetadataCache) fence(id uint64) gofuse.Status {
	if c == nil || id == 0 {
		return gofuse.OK
	}
	if c.notify == nil {
		return gofuse.ENOSYS
	}
	status := c.notify(id, -1, 0)
	if status == gofuse.ENOENT {
		return gofuse.OK
	} // already forgotten
	return status
}
func (c *exclusiveMetadataCache) begin(ids ...uint64) gofuse.Status {
	if c == nil {
		return gofuse.OK
	}
	c.mu.Lock()
	c.active++
	c.epoch++
	c.mu.Unlock()
	for i, id := range ids {
		duplicate := false
		for _, previous := range ids[:i] {
			if previous == id {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		if status := c.fence(id); status != gofuse.OK {
			c.end()
			return status
		}
	}
	return gofuse.OK
}
func (c *exclusiveMetadataCache) end() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.epoch++
	c.active--
	c.mu.Unlock()
}
func (n *Node) fenceRenameAttributes(parentChanged bool, nodes ...*fusefs.Inode) gofuse.Status {
	if n.metadataCache == nil {
		return gofuse.OK
	}
	for i, inode := range nodes {
		if inode != nil {
			if i > 0 && inode == nodes[0] {
				continue
			}
			// The bridge's protocol ID may differ from StableAttr.Ino.
			off := int64(-1)
			if parentChanged && n.metadataCache.cacheDirectories && inode.StableAttr().Mode == syscall.S_IFDIR {
				// The moved directory's mtime/i_version do not change, but its
				// cached virtual '..' does. VFS locks cross-directory rename's
				// child directories, preventing getdents from refilling the old
				// parent between this page invalidation and the commit.
				off = 0
			}
			status := gofuse.Status(inode.NotifyContent(off, 0))
			if status != gofuse.OK && status != gofuse.ENOENT {
				return status
			}
		}
	}
	return gofuse.OK
}

func (b *rawFileSystem) Init(server *gofuse.Server) {
	b.RawFileSystem.Init(server)
	if b.metadataCache != nil {
		b.metadataCache.notify = server.InodeNotify
		b.metadataCache.cacheDirectories = server.KernelSettings().SupportsVersion(7, 28)
	}
}

func (b *rawFileSystem) Mkdir(cancel <-chan struct{}, in *gofuse.MkdirIn, name string, out *gofuse.EntryOut) gofuse.Status {
	failure := b.metadataCache.begin(in.NodeId)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()

	return b.RawFileSystem.Mkdir(cancel, in, name, out)
}

func (b *rawFileSystem) Mknod(cancel <-chan struct{}, in *gofuse.MknodIn, name string, out *gofuse.EntryOut) gofuse.Status {
	failure := b.metadataCache.begin(in.NodeId)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()

	return b.RawFileSystem.Mknod(cancel, in, name, out)
}

func (b *rawFileSystem) Create(cancel <-chan struct{}, in *gofuse.CreateIn, name string, out *gofuse.CreateOut) gofuse.Status {
	failure := b.metadataCache.begin(in.NodeId)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()

	return b.RawFileSystem.Create(cancel, in, name, out)
}

func (b *rawFileSystem) Symlink(cancel <-chan struct{}, in *gofuse.InHeader, target, name string, out *gofuse.EntryOut) gofuse.Status {
	failure := b.metadataCache.begin(in.NodeId)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()

	return b.RawFileSystem.Symlink(cancel, in, target, name, out)
}

func (b *rawFileSystem) Link(cancel <-chan struct{}, in *gofuse.LinkIn, name string, out *gofuse.EntryOut) gofuse.Status {
	failure := b.metadataCache.begin(in.NodeId, in.Oldnodeid)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()

	status := b.RawFileSystem.Link(cancel, in, name, out)
	if b.metadataCache != nil {
		// This is an existing inode. Another mutation may have overtaken the
		// returned snapshot, unlike an inode's first create reply.
		out.SetAttrTimeout(0)
	}
	return status
}

func (b *rawFileSystem) Unlink(cancel <-chan struct{}, in *gofuse.InHeader, name string) gofuse.Status {
	failure := b.metadataCache.begin(in.NodeId)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()

	return b.RawFileSystem.Unlink(cancel, in, name)
}

func (b *rawFileSystem) Rmdir(cancel <-chan struct{}, in *gofuse.InHeader, name string) gofuse.Status {
	failure := b.metadataCache.begin(in.NodeId)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()

	return b.RawFileSystem.Rmdir(cancel, in, name)
}

func (b *rawFileSystem) Rename(cancel <-chan struct{}, in *gofuse.RenameIn, oldName, newName string) gofuse.Status {
	failure := b.metadataCache.begin(in.NodeId, in.Newdir)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()

	return b.RawFileSystem.Rename(cancel, in, oldName, newName)
}

func (b *rawFileSystem) Write(cancel <-chan struct{}, in *gofuse.WriteIn, data []byte) (uint32, gofuse.Status) {
	// Cached ordinary writes advance Linux's attribute version on return,
	// including errors. Mapped page writeback only invalidates a mask.
	var ids []uint64
	if writeNeedsMetadataFence(in) {
		ids = []uint64{in.NodeId}
	}
	failure := b.metadataCache.begin(ids...)
	if failure != gofuse.OK {
		return 0, failure
	}
	defer b.metadataCache.end()
	return b.RawFileSystem.Write(cancel, in, data)
}
func (b *rawFileSystem) Writev(cancel <-chan struct{}, in *gofuse.WriteIn, data [][]byte) (uint32, gofuse.Status) {
	var ids []uint64
	if writeNeedsMetadataFence(in) {
		ids = []uint64{in.NodeId}
	}
	failure := b.metadataCache.begin(ids...)
	if failure != gofuse.OK {
		return 0, failure
	}
	defer b.metadataCache.end()
	return b.RawFileSystem.Writev(cancel, in, data)
}

func (b *rawFileSystem) SetAttr(cancel <-chan struct{}, in *gofuse.SetAttrIn, out *gofuse.AttrOut) gofuse.Status {
	// Linux's successful SETATTR reply advances its attribute version. Local
	// core failures publish no new inode attributes; flushing pending writes
	// persists size/times already visible through GetAttr. Other Access
	// implementations retain their explicit attribute notification.
	var ids []uint64
	if b.metadataCache != nil && !b.metadataCache.setAttrFailureAtomic {
		ids = []uint64{in.NodeId}
	}
	failure := b.metadataCache.begin(ids...)
	if failure != gofuse.OK {
		return failure
	}
	defer b.metadataCache.end()
	status := b.RawFileSystem.SetAttr(cancel, in, out)
	if b.metadataCache != nil {
		out.SetTimeout(0)
	}
	return status
}
