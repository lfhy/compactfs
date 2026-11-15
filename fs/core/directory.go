package core

import (
	"context"

	"github.com/lfhy/compactfs/fs/meta"
)

// DirectoryNamesProvider is an optional local fast path for name-only scans.
// It does not fetch mutable attributes or establish a durability boundary.
// Implementations without it continue through Access.ReadDirectory.
type DirectoryNamesProvider interface {
	ReadDirectoryNames(context.Context, uint64, string, int) ([]meta.DirectoryItem, error)
}

// DirectoryEntryCounter is an optional sizing hint for FUSE directory
// indexes. It provides no snapshot or consistency guarantee.
type DirectoryEntryCounter interface {
	DirectoryEntryCount(context.Context, uint64) (int, error)
}

func (f *FileSystem) ReadDirectoryNames(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.DirectoryItem, error) {
	return f.namespace.ReadDirNames(ctx, parent, cursor, limit)
}

func (f *FileSystem) DirectoryEntryCount(ctx context.Context, parent uint64) (int, error) {
	return f.namespace.DirectoryEntryCount(ctx, parent)
}
