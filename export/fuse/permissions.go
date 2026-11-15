package fuse

import (
	"context"
	"fmt"
	"os"
	"syscall"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Shared immutable mount policy; no per-inode permission or identity cache.
type permissions struct {
	uid, gid       uint32
	fixUID, fixGID bool
	fmask, dmask   uint32
}

func newPermissions(options Options) (permissions, error) {
	for _, mask := range []struct {
		name  string
		value uint32
	}{{"umask", options.Umask}, {"fmask", options.Fmask}, {"dmask", options.Dmask}} {
		if mask.value & ^uint32(0o777) != 0 {
			return permissions{}, fmt.Errorf("%s must be between 000 and 777", mask.name)
		}
	}
	p := permissions{fmask: options.Umask | options.Fmask, dmask: options.Umask | options.Dmask}
	if options.UID != nil {
		p.uid, p.fixUID = *options.UID, true
		if p.uid == ^uint32(0) {
			return permissions{}, fmt.Errorf("UID must not be the reserved value 4294967295")
		}
	}
	if options.GID != nil {
		p.gid, p.fixGID = *options.GID, true
		if p.gid == ^uint32(0) {
			return permissions{}, fmt.Errorf("GID must not be the reserved value 4294967295")
		}
	}
	return p, nil
}

func (p permissions) mode(kind meta.Kind, mode uint32) uint32 {
	if kind == meta.KindSymlink {
		return 0777
	}
	mask := p.fmask
	if kind == meta.KindDirectory {
		mask = p.dmask
	}
	return mode & 0o7777 &^ mask
}

func (p permissions) attrInPlace(entry *meta.Entry) {
	if p.fmask == 0 && p.dmask == 0 && !p.fixUID && !p.fixGID {
		return
	}
	entry.Mode = p.mode(entry.Kind, entry.Mode)
	if p.fixUID {
		entry.UID = p.uid
	}
	if p.fixGID {
		entry.GID = p.gid
	}
}

func (p permissions) attr(entry meta.Entry) meta.Entry {
	// The default mount policy leaves metadata unchanged.  Directory scans call
	// this for every authoritative READDIRPLUS lookup; avoid the kind/mask and
	// identity branches on that common path while retaining the same value-copy
	// semantics for configured views.
	if p.fmask == 0 && p.dmask == 0 && !p.fixUID && !p.fixGID {
		return entry
	}
	entry.Mode = p.mode(entry.Kind, entry.Mode)
	if p.fixUID {
		entry.UID = p.uid
	}
	if p.fixGID {
		entry.GID = p.gid
	}
	return entry
}

// fillEntry writes one READDIRPLUS attribute reply directly from the current
// directory entry.  The common default mount policy does not need an Entry
// copy before formatting; configured masks or fixed identities retain the same
// view transformation on a short local copy.
func (p permissions) fillEntry(out *gofuse.EntryOut, entry *meta.Entry, ttl time.Duration) {
	if p.fmask != 0 || p.dmask != 0 || p.fixUID || p.fixGID {
		view := *entry
		view.Mode = p.mode(view.Kind, view.Mode)
		if p.fixUID {
			view.UID = p.uid
		}
		if p.fixGID {
			view.GID = p.gid
		}
		entry = &view
	}
	fillAttrPtr(&out.Attr, entry)
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
}

func (n *Node) createAttributes(ctx context.Context, kind meta.Kind, mode uint32) (uint32, uint32, uint32, syscall.Errno) {
	uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
	if caller, ok := gofuse.FromContext(ctx); ok {
		uid, gid = caller.Uid, caller.Gid
	}
	parent, err := n.FS.GetAttr(ctx, n.Entry.Inode)
	if err != nil {
		return 0, 0, 0, core.RequestErrno(ctx, err)
	}
	parent = n.permissions.attr(parent)
	if parent.Mode&syscall.S_ISGID != 0 {
		gid = parent.GID
		if kind == meta.KindDirectory {
			mode |= syscall.S_ISGID
		}
	}
	entry := n.permissions.attr(meta.Entry{Kind: kind, Mode: mode, UID: uid, GID: gid})
	return entry.Mode, entry.UID, entry.GID, 0
}
