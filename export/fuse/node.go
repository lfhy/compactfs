// Package fuse exports the shared compactfs engine through FUSE.
package fuse

import (
	"context"
	"math"
	"sort"
	"syscall"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	storagefs "github.com/lfhy/compactfs/fs"
	"github.com/lfhy/compactfs/metadata"
)

// Node is one directory or regular file inode. Metadata remains authoritative;
// the embedded go-fuse inode only holds kernel-side references and children.
type Node struct {
	fusefs.Inode
	FS      *storagefs.FileSystem
	attrTTL time.Duration
	Entry   metadata.Entry
}

func (n *Node) Lookup(ctx context.Context, name string, out *gofuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if n.Entry.Kind != metadata.KindDirectory {
		return nil, syscall.ENOTDIR
	}
	entry, err := n.FS.Namespace().Lookup(n.Entry.Inode, name)
	if err != nil {
		return nil, storagefs.Errno(err)
	}
	child := n.newChild(ctx, entry)
	if !n.AddChild(name, child, false) {
		child = n.GetChild(name)
	}
	fillEntry(out, entry, n.attrTTL)
	return child, 0
}

func (n *Node) Getattr(_ context.Context, _ fusefs.FileHandle, out *gofuse.AttrOut) syscall.Errno {
	entry, err := n.FS.Attr(n.Entry.Inode)
	if err != nil {
		return storagefs.Errno(err)
	}
	fillAttr(&out.Attr, entry)
	out.SetTimeout(n.attrTTL)
	return 0
}

func (n *Node) Opendir(_ context.Context) syscall.Errno {
	if n.Entry.Kind != metadata.KindDirectory {
		return syscall.ENOTDIR
	}
	return 0
}

func (n *Node) Readdir(_ context.Context) (fusefs.DirStream, syscall.Errno) {
	entries, err := n.FS.Namespace().List(n.Entry.Inode)
	if err != nil {
		return nil, storagefs.Errno(err)
	}
	items := make([]gofuse.DirEntry, 0, len(entries))
	for _, entry := range entries {
		items = append(items, gofuse.DirEntry{Ino: entry.Inode, Name: entry.Name, Mode: typeMode(entry)})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
	return fusefs.NewListDirStream(items), 0
}

func (n *Node) Open(_ context.Context, _ uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	if n.Entry.Kind != metadata.KindFile {
		return nil, 0, syscall.EISDIR
	}
	// Direct I/O lets the kernel issue large concurrent FUSE requests without
	// first copying the stream through its page cache. Decoded backend chunks
	// are shared by the filesystem, while mutable writes have explicit
	// write-back ownership in Handle.
	flags := uint32(gofuse.FOPEN_DIRECT_IO)
	if n.FS.HasWriteback() {
		flags |= gofuse.FOPEN_PARALLEL_DIRECT_WRITES
	}
	handle, err := n.FS.Open(n.Entry.Inode)
	if err != nil {
		return nil, 0, storagefs.Errno(err)
	}
	return &Handle{file: handle}, flags, 0
}

func (n *Node) Create(ctx context.Context, name string, _ uint32, mode uint32, out *gofuse.EntryOut) (*fusefs.Inode, fusefs.FileHandle, uint32, syscall.Errno) {
	entry, err := n.FS.Namespace().Create(ctx, n.Entry.Inode, name, metadata.KindFile, mode&0o7777, 0, 0)
	if err != nil {
		return nil, nil, 0, storagefs.Errno(err)
	}
	child := n.newChild(ctx, entry)
	n.AddChild(name, child, false)
	fillEntry(out, entry, n.attrTTL)
	flags := uint32(0)
	if n.FS.HasWriteback() {
		flags = gofuse.FOPEN_DIRECT_IO | gofuse.FOPEN_PARALLEL_DIRECT_WRITES
	}
	handle, err := n.FS.Open(entry.Inode)
	if err != nil {
		return nil, nil, 0, storagefs.Errno(err)
	}
	return child, &Handle{file: handle}, flags, 0
}

func (n *Node) Mkdir(ctx context.Context, name string, mode uint32, out *gofuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	entry, err := n.FS.Namespace().Create(ctx, n.Entry.Inode, name, metadata.KindDirectory, mode&0o7777, 0, 0)
	if err != nil {
		return nil, storagefs.Errno(err)
	}
	child := n.newChild(ctx, entry)
	n.AddChild(name, child, false)
	fillEntry(out, entry, n.attrTTL)
	return child, 0
}

func (n *Node) Unlink(ctx context.Context, name string) syscall.Errno {
	entry, err := n.FS.Namespace().Lookup(n.Entry.Inode, name)
	if err != nil {
		return storagefs.Errno(err)
	}
	if entry.Kind != metadata.KindFile {
		return syscall.EISDIR
	}
	if err := n.FS.Remove(ctx, entry.Inode); err != nil {
		return storagefs.Errno(err)
	}
	n.RmChild(name)
	return 0
}

func (n *Node) Rmdir(ctx context.Context, name string) syscall.Errno {
	entry, err := n.FS.Namespace().Lookup(n.Entry.Inode, name)
	if err != nil {
		return storagefs.Errno(err)
	}
	if entry.Kind != metadata.KindDirectory {
		return syscall.ENOTDIR
	}
	if err := n.FS.Remove(ctx, entry.Inode); err != nil {
		return storagefs.Errno(err)
	}
	n.RmChild(name)
	return 0
}

func (n *Node) Rename(ctx context.Context, name string, newParent fusefs.InodeEmbedder, newName string, _ uint32) syscall.Errno {
	entry, err := n.FS.Namespace().Lookup(n.Entry.Inode, name)
	if err != nil {
		return storagefs.Errno(err)
	}
	parent, ok := newParent.(*Node)
	if !ok || parent.FS != n.FS {
		return syscall.EXDEV
	}
	if err := n.FS.Namespace().Rename(ctx, entry.Inode, parent.Entry.Inode, newName); err != nil {
		return storagefs.Errno(err)
	}
	n.RmChild(name)
	child := parent.newChild(ctx, mustEntry(n.FS.Namespace().Get(entry.Inode)))
	parent.AddChild(newName, child, true)
	return 0
}

func (n *Node) Setattr(ctx context.Context, _ fusefs.FileHandle, in *gofuse.SetAttrIn, out *gofuse.AttrOut) syscall.Errno {
	update := storagefs.AttrUpdate{}
	if value, ok := in.GetSize(); ok {
		if value > math.MaxInt64 {
			return syscall.EFBIG
		}
		size := int64(value)
		update.Size = &size
	}
	if value, ok := in.GetMode(); ok {
		update.Mode = &value
	}
	if value, ok := in.GetUID(); ok {
		update.UID = &value
	}
	if value, ok := in.GetGID(); ok {
		update.GID = &value
	}
	if value, ok := in.GetMTime(); ok {
		update.ModTime = &value
	}
	entry, err := n.FS.SetAttr(ctx, n.Entry.Inode, update)
	if err != nil {
		return storagefs.Errno(err)
	}
	fillAttr(&out.Attr, entry)
	return 0
}

func (n *Node) newChild(ctx context.Context, entry metadata.Entry) *fusefs.Inode {
	child := &Node{FS: n.FS, Entry: entry, attrTTL: n.attrTTL}
	return n.NewPersistentInode(ctx, child, fusefs.StableAttr{Ino: entry.Inode, Mode: typeMode(entry)})
}

func fillEntry(out *gofuse.EntryOut, entry metadata.Entry, ttl time.Duration) {
	fillAttr(&out.Attr, entry)
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
}

func fillAttr(out *gofuse.Attr, entry metadata.Entry) {
	out.Ino = entry.Inode
	out.Size = uint64(entry.Size)
	out.Mode = typeMode(entry) | entry.Mode
	out.Nlink = 1
	out.Uid = entry.UID
	out.Gid = entry.GID
	if !entry.ModTime.IsZero() {
		out.Mtime = uint64(entry.ModTime.Unix())
		out.Mtimensec = uint32(entry.ModTime.Nanosecond())
	}
	out.Blksize = 4096
	out.Blocks = uint64((entry.Size + 511) / 512)
}

func typeMode(entry metadata.Entry) uint32 {
	if entry.Kind == metadata.KindDirectory {
		return syscall.S_IFDIR
	}
	return syscall.S_IFREG
}

func mustEntry(entry metadata.Entry, err error) metadata.Entry {
	if err != nil {
		return metadata.Entry{}
	}
	return entry
}

var _ fusefs.InodeEmbedder = (*Node)(nil)
var _ fusefs.NodeLookuper = (*Node)(nil)
var _ fusefs.NodeGetattrer = (*Node)(nil)
var _ fusefs.NodeReaddirer = (*Node)(nil)
var _ fusefs.NodeOpendirer = (*Node)(nil)
var _ fusefs.NodeOpener = (*Node)(nil)
var _ fusefs.NodeCreater = (*Node)(nil)
var _ fusefs.NodeMkdirer = (*Node)(nil)
var _ fusefs.NodeUnlinker = (*Node)(nil)
var _ fusefs.NodeRmdirer = (*Node)(nil)
var _ fusefs.NodeRenamer = (*Node)(nil)
var _ fusefs.NodeSetattrer = (*Node)(nil)
var _ fusefs.FileReader = (*Handle)(nil)
var _ fusefs.FileWriter = (*Handle)(nil)
var _ fusefs.FileFlusher = (*Handle)(nil)
var _ fusefs.FileFsyncer = (*Handle)(nil)
var _ fusefs.FileReleaser = (*Handle)(nil)
