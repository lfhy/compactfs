// Package fuse exports the shared compactfs engine through FUSE.
package fuse

import (
	"context"
	"math"
	"syscall"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Node is one namespace inode. Metadata remains authoritative;
// the embedded go-fuse inode only holds kernel-side references and children.
type Node struct {
	fusefs.Inode
	FS            core.Access
	attrTTL       time.Duration
	Entry         meta.Entry
	permissions   permissions
	directIO      bool
	metadataCache *exclusiveMetadataCache
}

func (n *Node) Lookup(ctx context.Context, name string, out *gofuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if n.Entry.Kind != meta.KindDirectory {
		return nil, syscall.ENOTDIR
	}
	entry, err := n.FS.Lookup(ctx, n.Entry.Inode, name)
	if err != nil {
		return nil, core.RequestErrno(ctx, err)
	}
	// Attributes belong to the inode; the requested name belongs to its
	// directory entry and may be one of several hard links.
	entry.Parent, entry.Name = n.Entry.Inode, name
	fillEntry(out, n.permissions.attr(entry), n.attrTTL)
	return n.newChild(ctx, entry), 0
}

func (n *Node) Getattr(ctx context.Context, _ fusefs.FileHandle, out *gofuse.AttrOut) syscall.Errno {
	entry, err := n.FS.GetAttr(ctx, n.Entry.Inode)
	if err != nil {
		return core.RequestErrno(ctx, err)
	}
	fillAttr(&out.Attr, n.permissions.attr(entry))
	out.SetTimeout(n.attrTTL)
	return 0
}

func (n *Node) Opendir(_ context.Context) syscall.Errno {
	if n.Entry.Kind != meta.KindDirectory {
		return syscall.ENOTDIR
	}
	return 0
}

func (n *Node) Open(ctx context.Context, _ uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	if n.Entry.Kind == meta.KindDirectory {
		return nil, 0, syscall.EISDIR
	}
	if n.Entry.Kind != meta.KindFile {
		return nil, 0, syscall.EINVAL
	}
	handle, err := n.FS.OpenData(ctx, n.Entry.Inode)
	if err != nil {
		return nil, 0, core.RequestErrno(ctx, err)
	}
	return n.fileHandle(handle), n.fileOpenFlags(), 0
}

func (n *Node) fileHandle(file core.DataFile) fusefs.FileHandle {
	handle := newHandle(file)
	handle.remote = n.FS.IsRemote()
	return handle
}

// Every handle, including the first Create FD and reconstructed children, uses
// the same mount policy. Remote reads must continue through the authority Gate.
func (n *Node) fileOpenFlags() uint32 {
	if !n.directIO && !n.FS.IsRemote() {
		return 0
	}
	flags := uint32(gofuse.FOPEN_DIRECT_IO)
	if n.FS.HasWriteback() {
		flags |= gofuse.FOPEN_PARALLEL_DIRECT_WRITES
	}
	return flags
}

func (n *Node) Create(ctx context.Context, name string, _ uint32, mode uint32, out *gofuse.EntryOut) (*fusefs.Inode, fusefs.FileHandle, uint32, syscall.Errno) {
	mode, uid, gid, status := n.createAttributes(ctx, meta.KindFile, mode)
	if status != 0 {
		return nil, nil, 0, status
	}
	entry, err := n.FS.Create(ctx, n.Entry.Inode, name, meta.KindFile, mode, uid, gid)
	if err != nil {
		return nil, nil, 0, core.RequestErrno(ctx, err)
	}
	child := n.newChild(ctx, entry)
	fillEntry(out, n.permissions.attr(entry), n.attrTTL)
	// Create has already published the name. Finish obtaining its first handle
	// even if the original request is interrupted: EINTR here would replay an
	// accepted O_EXCL create and incorrectly report EEXIST. Preserve Caller and
	// other request values, with an independent bound for the remote RPC.
	openCtx := context.WithoutCancel(ctx)
	if n.FS.IsRemote() {
		var cancel context.CancelFunc
		openCtx, cancel = context.WithTimeout(openCtx, 30*time.Second)
		defer cancel()
	}
	var handle core.DataFile
	var openErr error
	if opener, ok := n.FS.(interface {
		OpenCreatedData(context.Context, meta.Entry) (core.DataFile, error)
	}); ok {
		handle, openErr = opener.OpenCreatedData(openCtx, entry)
	} else {
		handle, openErr = n.FS.OpenData(openCtx, entry.Inode)
	}
	if openErr != nil {
		return nil, nil, 0, core.RequestErrno(openCtx, openErr)
	}
	return child, n.fileHandle(handle), n.fileOpenFlags(), 0
}

func (n *Node) Mkdir(ctx context.Context, name string, mode uint32, out *gofuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	mode, uid, gid, status := n.createAttributes(ctx, meta.KindDirectory, mode)
	if status != 0 {
		return nil, status
	}
	entry, err := n.FS.Create(ctx, n.Entry.Inode, name, meta.KindDirectory, mode, uid, gid)
	if err != nil {
		return nil, core.RequestErrno(ctx, err)
	}
	child := n.newChild(ctx, entry)
	fillEntry(out, n.permissions.attr(entry), n.attrTTL)
	return child, 0
}

// Mknod stores the path and attributes only. Linux owns socket endpoints and
// FIFO buffers; their traffic does not pass through the chunk data backend.
func (n *Node) Mknod(ctx context.Context, name string, mode uint32, rdev uint32, out *gofuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	var kind meta.Kind
	switch mode & syscall.S_IFMT {
	case 0, syscall.S_IFREG:
		kind = meta.KindFile
	case syscall.S_IFCHR:
		kind = meta.KindCharDevice
	case syscall.S_IFBLK:
		kind = meta.KindBlockDevice
	case syscall.S_IFSOCK:
		kind = meta.KindSocket
	case syscall.S_IFIFO:
		kind = meta.KindFIFO
	default:
		return nil, syscall.EOPNOTSUPP
	}
	mode, uid, gid, status := n.createAttributes(ctx, kind, mode)
	if status != 0 {
		return nil, status
	}
	var entry meta.Entry
	var err error
	if kind == meta.KindCharDevice || kind == meta.KindBlockDevice {
		entry, err = n.FS.CreateDevice(ctx, n.Entry.Inode, name, kind, mode, uid, gid, rdev)
	} else {
		entry, err = n.FS.Create(ctx, n.Entry.Inode, name, kind, mode, uid, gid)
	}
	if err != nil {
		return nil, core.RequestErrno(ctx, err)
	}
	child := n.newChild(ctx, entry)
	fillEntry(out, n.permissions.attr(entry), n.attrTTL)
	return child, 0
}

func (n *Node) Unlink(ctx context.Context, name string) syscall.Errno {
	if err := n.FS.Unlink(ctx, n.Entry.Inode, name, meta.UnlinkNonDirectory); err != nil {
		return core.RequestErrno(ctx, err)
	}
	return 0
}

func (n *Node) Rmdir(ctx context.Context, name string) syscall.Errno {
	if err := n.FS.Unlink(ctx, n.Entry.Inode, name, meta.UnlinkDirectory); err != nil {
		return core.RequestErrno(ctx, err)
	}
	return 0
}

func (n *Node) Rename(ctx context.Context, name string, newParent fusefs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	parent, ok := newParent.(*Node)
	if !ok || parent == nil || parent.FS != n.FS {
		return syscall.EXDEV
	}
	var source, target *fusefs.Inode
	source, target = n.GetChild(name), parent.GetChild(newName)
	if n.metadataCache != nil && n.metadataCache.renameAtNode {
		// Proof is read-only. The attribute interval starts before every
		// notification and any core mutation, including generic fallbacks.
		sourceID := n.renameScopedSource(ctx, parent, source, target, name, newName, flags)
		newParentID := parent.NodeID()
		if status := n.metadataCache.beginRenameAttrs(n.NodeID(), newParentID, sourceID); status != gofuse.OK {
			return syscall.Errno(status)
		}
		defer n.metadataCache.endRenameAttrs(n.NodeID(), sourceID)
	}
	// Capture both adapters before the bridge moves/exchanges its children.
	// Attribute invalidation (and read-only directory pages on a cross-parent
	// move) is safe here; entry/delete notifications are not.
	if status := n.fenceRenameAttributes(n.Entry.Inode != parent.Entry.Inode, source, target); status != 0 {
		return syscall.Errno(status)
	}
	if err := n.FS.RenameEntryFlags(ctx, n.Entry.Inode, name, parent.Entry.Inode, newName, meta.RenameFlags(flags)); err != nil {
		return core.RequestErrno(ctx, err)
	}
	// go-fuse updates its dentry cache after this authoritative path mutation.
	return 0
}

func (n *Node) Link(ctx context.Context, target fusefs.InodeEmbedder, name string, out *gofuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	source, ok := target.(*Node)
	if !ok || source.FS != n.FS {
		return nil, syscall.EXDEV
	}
	entry, err := n.FS.Link(ctx, source.Entry.Inode, n.Entry.Inode, name)
	if err != nil {
		return nil, core.RequestErrno(ctx, err)
	}
	fillEntry(out, n.permissions.attr(entry), n.attrTTL)
	return source.EmbeddedInode(), 0
}

func (n *Node) Setattr(ctx context.Context, _ fusefs.FileHandle, in *gofuse.SetAttrIn, out *gofuse.AttrOut) syscall.Errno {
	update := core.AttrUpdate{}
	if raw, ok := in.GetSize(); ok {
		if raw > math.MaxInt64 {
			return syscall.EFBIG
		}
		size := int64(raw)
		update.Size = &size
	}
	if raw, ok := in.GetMode(); ok {
		value := raw
		value = n.permissions.mode(n.Entry.Kind, value)
		update.Mode = &value
	}
	if raw, ok := in.GetUID(); ok {
		if n.permissions.fixUID && raw != n.permissions.uid {
			return syscall.EPERM
		}
		value := raw
		update.UID = &value
	}
	if raw, ok := in.GetGID(); ok {
		if n.permissions.fixGID && raw != n.permissions.gid {
			return syscall.EPERM
		}
		value := raw
		update.GID = &value
	}
	var now time.Time
	if in.Valid&(gofuse.FATTR_MTIME_NOW|gofuse.FATTR_ATIME_NOW) != 0 {
		now = time.Now().UTC()
	}
	if raw, ok := in.GetMTime(); ok {
		value := raw
		if in.Valid&gofuse.FATTR_MTIME_NOW != 0 {
			value = now
		}
		update.ModTime = &value
	}
	if raw, ok := in.GetATime(); ok {
		value := raw
		if in.Valid&gofuse.FATTR_ATIME_NOW != 0 {
			value = now
		}
		update.AccessTime = &value
	}
	entry, err := n.FS.SetAttr(ctx, n.Entry.Inode, update)
	if err != nil {
		return core.RequestErrno(ctx, err)
	}
	n.permissions.attrInPlace(&entry)
	fillAttrPtr(&out.Attr, &entry)
	out.SetTimeout(n.attrTTL)
	return 0
}

// The bridge installs or removes mutation results only after a successful
// callback, and owns the corresponding lookup references and child links.
// newChildState is the child lookup used by READDIRPLUS. The boolean tells
// callers whether the dentry was already linked under this parent; the bridge
// can then use its existing-dentry lookup credit path instead of repeating
// identity publication for a stable inode.
func (n *Node) newChildState(ctx context.Context, entry meta.Entry) (*fusefs.Inode, bool) {
	if child := n.GetChild(entry.Name); child != nil {
		stable := child.StableAttr()
		if stable.Ino == entry.Inode && stable.Mode == typeMode(entry) {
			// Attributes were fetched for this operation, not from this adapter.
			// The bridge still registers this reply's lookup reference, and FORGET
			// remains free to detach the adapter after its final reference.
			return child, true
		}
	}
	child := &Node{FS: n.FS, Entry: entry, attrTTL: n.attrTTL, permissions: n.permissions, directIO: n.directIO, metadataCache: n.metadataCache}
	// Metadata owns the inode. Kernel FORGET may release this adapter and a
	// later lookup reconstructs it using the same stable inode number.
	return n.NewInode(ctx, child, fusefs.StableAttr{Ino: entry.Inode, Mode: typeMode(entry)}), false
}

func (n *Node) newChild(ctx context.Context, entry meta.Entry) *fusefs.Inode {
	child, _ := n.newChildState(ctx, entry)
	return child
}

func fillEntry(out *gofuse.EntryOut, entry meta.Entry, ttl time.Duration) {
	fillAttr(&out.Attr, entry)
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
}

func fillAttr(out *gofuse.Attr, entry meta.Entry) {
	fillAttrPtr(out, &entry)
}

func fillAttrPtr(out *gofuse.Attr, entry *meta.Entry) {
	out.Ino = entry.Inode
	out.Rdev = entry.Rdev
	out.Size = uint64(entry.Size)
	out.Mode = typeModePtr(entry) | entry.Mode
	out.Nlink = uint32(entry.Nlink)

	out.Uid = entry.UID
	out.Gid = entry.GID
	if !entry.ModTime.IsZero() {
		out.Mtime = uint64(entry.ModTime.Unix())
		out.Mtimensec = uint32(entry.ModTime.Nanosecond())
	}
	if !entry.AccessTime.IsZero() {
		out.Atime = uint64(entry.AccessTime.Unix())
		out.Atimensec = uint32(entry.AccessTime.Nanosecond())
	}
	if !entry.ChangeTime.IsZero() {
		out.Ctime = uint64(entry.ChangeTime.Unix())
		out.Ctimensec = uint32(entry.ChangeTime.Nanosecond())
	}
	out.Blksize = 4096
	out.Blocks = uint64((entry.Size + 511) / 512)
}

func typeMode(entry meta.Entry) uint32 {
	return typeModePtr(&entry)
}

func typeModePtr(entry *meta.Entry) uint32 {
	switch entry.Kind {
	case meta.KindDirectory:
		return syscall.S_IFDIR
	case meta.KindSocket:
		return syscall.S_IFSOCK
	case meta.KindFIFO:
		return syscall.S_IFIFO
	case meta.KindSymlink:
		return syscall.S_IFLNK
	case meta.KindCharDevice:
		return syscall.S_IFCHR
	case meta.KindBlockDevice:
		return syscall.S_IFBLK
	}
	return syscall.S_IFREG
}

var _ fusefs.InodeEmbedder = (*Node)(nil)
var _ fusefs.NodeLookuper = (*Node)(nil)
var _ fusefs.NodeGetattrer = (*Node)(nil)
var _ fusefs.NodeOpendirHandler = (*Node)(nil)
var _ fusefs.NodeOpendirer = (*Node)(nil)
var _ fusefs.NodeOpener = (*Node)(nil)
var _ fusefs.NodeCreater = (*Node)(nil)
var _ fusefs.NodeMkdirer = (*Node)(nil)
var _ fusefs.NodeMknoder = (*Node)(nil)
var _ fusefs.NodeLinker = (*Node)(nil)
var _ fusefs.NodeUnlinker = (*Node)(nil)
var _ fusefs.NodeRmdirer = (*Node)(nil)
var _ fusefs.NodeRenamer = (*Node)(nil)
var _ fusefs.NodeSetattrer = (*Node)(nil)
var _ fusefs.FileReader = (*Handle)(nil)
var _ fusefs.FileWriter = (*Handle)(nil)
var _ fusefs.FileFlusher = (*Handle)(nil)
var _ fusefs.FileFsyncer = (*Handle)(nil)
var _ fusefs.FileReleaser = (*Handle)(nil)

func (n *Node) Symlink(ctx context.Context, target, name string, out *gofuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	_, uid, gid, status := n.createAttributes(ctx, meta.KindSymlink, 0777)
	if status != 0 {
		return nil, status
	}
	entry, err := n.FS.Symlink(ctx, n.Entry.Inode, name, target, uid, gid)
	if err != nil {
		return nil, core.RequestErrno(ctx, err)
	}
	child := n.newChild(ctx, entry)
	fillEntry(out, n.permissions.attr(entry), n.attrTTL)
	return child, 0
}

func (n *Node) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	target, err := n.FS.Readlink(ctx, n.Entry.Inode)
	return []byte(target), core.RequestErrno(ctx, err)
}

var _ fusefs.NodeSymlinker = (*Node)(nil)
var _ fusefs.NodeReadlinker = (*Node)(nil)
