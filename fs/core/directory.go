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

// DirectoryPageReuseProvider lets a local exporter reuse its bounded
// attribute page backing array. It does not change visibility or ownership of
// the returned entries; the provider owns the buffer until its next call.
type DirectoryPageReuseProvider interface {
	ReadDirectoryPageInto(context.Context, uint64, string, int, []meta.Entry) ([]meta.Entry, error)
}

// DirectoryEntryCounter is an optional sizing hint for FUSE directory
// indexes. It provides no snapshot or consistency guarantee.
type DirectoryEntryCounter interface {
	DirectoryEntryCount(context.Context, uint64) (int, error)
}

func (f *FileSystem) ReadDirectoryNames(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.DirectoryItem, error) {
	return f.namespace.ReadDirNames(ctx, parent, cursor, limit)
}

func (f *FileSystem) ReadDirectoryPageInto(ctx context.Context, parent uint64, cursor string, limit int, reuse []meta.Entry) ([]meta.Entry, error) {
	return f.namespace.ReadDirPageInto(ctx, parent, cursor, limit, reuse)
}

func (f *FileSystem) DirectoryEntryCount(ctx context.Context, parent uint64) (int, error) {
	return f.namespace.DirectoryEntryCount(ctx, parent)
}
