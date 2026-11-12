package fuse

import (
	"bytes"
	"context"
	"strings"
	"syscall"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Linux checks the caller's DAC, capabilities and LSM policy before sending
// named xattr operations. Namespace/type restrictions also apply to direct Node
// callers; POSIX ACLs require chmod/inheritance support and remain unsupported.
func (n *Node) xattrNamespace(name string, write bool) syscall.Errno {
	if name == "" || strings.IndexByte(name, 0) >= 0 {
		return syscall.EINVAL
	}
	if len(name) > 255 {
		return syscall.ERANGE
	}
	switch {
	case strings.HasPrefix(name, "user."):
		if len(name) == len("user.") {
			return syscall.EINVAL
		}
		if n.Entry.Kind != meta.KindFile && n.Entry.Kind != meta.KindDirectory {
			if write {
				return syscall.EPERM
			}
			return syscall.ENODATA
		}
	case strings.HasPrefix(name, "trusted."):
		if len(name) == len("trusted.") {
			return syscall.EINVAL
		}
	case strings.HasPrefix(name, "security."):
		if len(name) == len("security.") {
			return syscall.EINVAL
		}
	default:
		return syscall.EOPNOTSUPP
	}
	return 0
}

func xattrReply(value, dest []byte) (uint32, syscall.Errno) {
	if len(dest) != 0 {
		if len(dest) < len(value) {
			return 0, syscall.ERANGE
		}
		copy(dest, value)
	}
	return uint32(len(value)), 0
}

func (n *Node) Getxattr(ctx context.Context, name string, dest []byte) (uint32, syscall.Errno) {
	if errno := n.xattrNamespace(name, false); errno != 0 {
		return 0, errno
	}
	value, err := n.FS.GetXattr(ctx, n.Entry.Inode, name)
	if err != nil {
		return 0, core.RequestErrno(ctx, err)
	}
	// Preserve storage's inode existence, cancellation and remote Gate checks,
	// while never exposing bytes from a custom Access as executable privileges.
	if name == "security.capability" {
		return 0, syscall.ENODATA
	}
	return xattrReply(value, dest)
}

func (n *Node) Setxattr(ctx context.Context, name string, value []byte, flags uint32) syscall.Errno {
	if errno := n.xattrNamespace(name, true); errno != 0 {
		return errno
	}
	if name == "security.capability" {
		return syscall.EOPNOTSUPP
	}
	return core.RequestErrno(ctx, n.FS.SetXattr(ctx, n.Entry.Inode, name, value, flags))
}

func (n *Node) Removexattr(ctx context.Context, name string) syscall.Errno {
	if errno := n.xattrNamespace(name, true); errno != 0 {
		return errno
	}
	return core.RequestErrno(ctx, n.FS.RemoveXattr(ctx, n.Entry.Inode, name))
}

func (n *Node) Listxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) {
	names, err := n.FS.ListXattr(ctx, n.Entry.Inode)
	if err != nil {
		return 0, core.RequestErrno(ctx, err)
	}
	// listxattr has no per-name VFS access check. In particular it must not
	// reveal trusted.* names to callers lacking CAP_SYS_ADMIN.
	trusted := canListTrustedXattrs(ctx)
	var visible []byte
	for len(names) != 0 {
		i := bytes.IndexByte(names, 0)
		if i < 0 {
			return 0, syscall.EIO
		}
		name := string(names[:i])
		if n.xattrNamespace(name, false) == 0 && name != "security.capability" && (trusted || !strings.HasPrefix(name, "trusted.")) {
			visible = append(visible, names[:i+1]...)
		}
		names = names[i+1:]
	}
	return xattrReply(visible, dest)
}

var _ fusefs.NodeGetxattrer = (*Node)(nil)
var _ fusefs.NodeSetxattrer = (*Node)(nil)
var _ fusefs.NodeRemovexattrer = (*Node)(nil)
var _ fusefs.NodeListxattrer = (*Node)(nil)
