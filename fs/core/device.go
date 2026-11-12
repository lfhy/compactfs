package core

import (
	"context"

	"github.com/lfhy/compactfs/fs/meta"
)

func (f *FileSystem) CreateDevice(ctx context.Context, parent uint64, name string, kind meta.Kind, mode, uid, gid, rdev uint32) (meta.Entry, error) {
	return f.namespace.CreateDevice(ctx, parent, name, kind, mode, uid, gid, rdev)
}
