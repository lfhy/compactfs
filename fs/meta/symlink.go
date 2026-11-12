package meta

import (
	"context"
	"strings"
	"syscall"
)

// MaxSymlinkTarget is Linux's maximum symlink target in bytes, excluding NUL.
const MaxSymlinkTarget = 4095

func validateSymlinkTarget(target string) error {
	if target == "" {
		return syscall.ENOENT
	}
	if len(target) > MaxSymlinkTarget {
		return syscall.ENAMETOOLONG
	}
	if strings.IndexByte(target, 0) >= 0 {
		return syscall.EINVAL
	}
	return nil
}

// Symlink atomically creates the inline target with its name and inode. A
// generic Create cannot publish a symlink without a target for later filling.
func (n *Namespace) Symlink(ctx context.Context, parent uint64, name, target string, uid, gid uint32) (Entry, error) {
	if err := validateSymlinkTarget(target); err != nil {
		return Entry{}, err
	}
	return n.create(ctx, parent, name, KindSymlink, 0777, uid, gid, target, 0)
}

func (n *Namespace) Readlink(inode uint64) (string, error) {
	entry, _, err := n.GetChunk(inode, -1)
	if err != nil {
		return "", err
	}
	if entry.Kind != KindSymlink {
		return "", syscall.EINVAL
	}
	return entry.SymlinkTarget, nil
}
