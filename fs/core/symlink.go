package core

import (
	"context"

	"github.com/lfhy/compactfs/fs/meta"
)

// Symlink stores its target inline as namespace metadata, with no DataFile or
// chunk allocation. Relative targets are interpreted only when resolving paths.
func (f *FileSystem) Symlink(ctx context.Context, parent uint64, name, target string, uid, gid uint32) (meta.Entry, error) {
	return f.namespace.Symlink(ctx, parent, name, target, uid, gid)
}

// Readlink returns the exact target bytes without resolving the target.
func (f *FileSystem) Readlink(ctx context.Context, inode uint64) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return f.namespace.Readlink(inode)
}
