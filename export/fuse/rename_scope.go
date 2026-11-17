package fuse

import (
	"context"
	"errors"
	"syscall"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// renameScopedSource proves an attribute set, not a mutation result. Its two
// reads rely on Mount's exclusive-writer contract and Linux's same-parent VFS
// rename locks: no other legitimate writer may replace either name or link the
// source between proof and commit. It never reads a Namespace/Engine directly.
// Missing/ambiguous bridge identity, aliases and every other rename stay global.
func (n *Node) renameScopedSource(ctx context.Context, parent *Node, source, target *fusefs.Inode, name, newName string, flags uint32) uint64 {
	if flags != 0 || parent != n || n.NodeID() == 0 || source == nil || target != nil || source.NodeID() == 0 {
		return 0
	}
	storage, ok := n.FS.(*core.FileSystem)
	if !ok {
		return 0
	}
	child, ok := source.Operations().(*Node)
	if !ok || child.FS != storage || child.metadataCache != n.metadataCache {
		return 0
	}
	entry, err := storage.Lookup(ctx, n.Entry.Inode, name)
	if err != nil || entry.Kind != meta.KindFile || entry.Nlink != 1 || entry.Inode != child.Entry.Inode ||
		source.StableAttr().Ino != entry.Inode || source.StableAttr().Mode != syscall.S_IFREG {
		return 0
	}
	if _, err := storage.Lookup(ctx, n.Entry.Inode, newName); !errors.Is(err, meta.ErrNotFound) {
		return 0
	}
	return source.NodeID()
}

// The outer raw interval covers bridge bookkeeping as well as Node.Rename.
// Only Node.Rename chooses and balances the GETATTR domain for this request.
func (c *exclusiveMetadataCache) beginRawRename() {
	c.mu.Lock()
	c.advanceEpochLocked()
	c.active++
	c.mu.Unlock()
}
func (c *exclusiveMetadataCache) endRawRename() {
	c.mu.Lock()
	c.advanceEpochLocked()
	c.active--
	c.mu.Unlock()
}

// A zero source selects the original generic GETATTR domain. The caller keeps
// the returned mode in a local scalar; overlapping operations never share it.
// Global entry-reply activity remains owned by the outer raw interval.
func (c *exclusiveMetadataCache) beginRenameAttrs(parent, newParent, source uint64) gofuse.Status {
	c.mu.Lock()
	c.advanceEpochLocked()
	if source == 0 {
		c.genericAttr.active++
		c.genericAttr.epoch = c.epoch
	} else {
		p, s := parent%uint64(len(c.attrStripes)), source%uint64(len(c.attrStripes))
		c.attrStripes[p].active++
		c.attrStripes[p].epoch = c.epoch
		if s != p {
			c.attrStripes[s].active++
			c.attrStripes[s].epoch = c.epoch
		}
	}
	c.mu.Unlock()
	if status := c.fence(parent); status != gofuse.OK {
		c.endRenameAttrs(parent, source)
		return status
	}
	if newParent != parent {
		if status := c.fence(newParent); status != gofuse.OK {
			c.endRenameAttrs(parent, source)
			return status
		}
	}
	return gofuse.OK
}
func (c *exclusiveMetadataCache) endRenameAttrs(parent, source uint64) {
	c.mu.Lock()
	c.advanceEpochLocked()
	if source == 0 {
		c.genericAttr.active--
		c.genericAttr.epoch = c.epoch
	} else {
		p, s := parent%uint64(len(c.attrStripes)), source%uint64(len(c.attrStripes))
		c.attrStripes[p].active--
		c.attrStripes[p].epoch = c.epoch
		if s != p {
			c.attrStripes[s].active--
			c.attrStripes[s].epoch = c.epoch
		}
	}
	c.mu.Unlock()
}
