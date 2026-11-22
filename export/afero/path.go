package afero

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

// All names address the virtual root, independently of the process cwd.
func cleanName(name string) (string, bool, error) {
	if name == "" {
		return "", false, os.ErrNotExist
	}
	if strings.IndexByte(name, 0) >= 0 || filepath.VolumeName(name) != "" {
		return "", false, os.ErrInvalid
	}
	name = filepath.ToSlash(name)
	return "/" + strings.TrimLeft(name, "/"), strings.HasSuffix(name, "/"), nil
}

func splitPath(clean string) []string {
	if clean == "/" {
		return nil
	}
	return strings.Split(strings.TrimPrefix(clean, "/"), "/")
}

func storageError(err error) error {
	switch {
	case errors.Is(err, meta.ErrNotFound), errors.Is(err, backend.ErrNotFound):
		return os.ErrNotExist
	case errors.Is(err, meta.ErrExists), errors.Is(err, backend.ErrExists):
		return os.ErrExist
	case errors.Is(err, meta.ErrVersionConflict):
		// Preserve the typed compare-and-swap cause while exposing the stable
		// POSIX status to afero callers.
		return errors.Join(syscall.ESTALE, err)
	case errors.Is(err, meta.ErrNotDirectory), errors.Is(err, meta.ErrIsDirectory),
		errors.Is(err, meta.ErrNotEmpty), errors.Is(err, meta.ErrInvalidName),
		errors.Is(err, meta.ErrInvalidMove), errors.Is(err, meta.ErrRootMutation),
		errors.Is(err, quota.ErrExceeded):
		return core.Errno(err)
	default:
		return err
	}
}

func pathError(op, name string, err error) error {
	if err == nil {
		return nil
	}
	return &os.PathError{Op: op, Path: name, Err: storageError(err)}
}

func (f *FS) ready() error {
	if f.closed.Load() {
		return os.ErrClosed
	}
	return f.ctx.Err()
}

// lookup is called with FS.mu held so path mutations in this adapter serialize.
func (f *FS) lookup(clean string, directory bool) (meta.Entry, error) {
	if directory && !strings.HasSuffix(clean, "/") {
		clean += "/"
	}
	result, err := core.ResolvePath(f.ctx, f.storage, clean, core.PathOptions{FollowFinal: true})
	return result.Entry, err
}

func (f *FS) lookupNoFollow(clean string, directory bool) (meta.Entry, error) {
	if directory && !strings.HasSuffix(clean, "/") {
		clean += "/"
	}
	result, err := core.ResolvePath(f.ctx, f.storage, clean, core.PathOptions{})
	return result.Entry, err
}

func (f *FS) parent(clean string) (meta.Entry, string, error) {
	clean = strings.TrimRight(clean, "/")
	if clean == "" {
		return meta.Entry{}, "", syscall.EBUSY
	}
	split := strings.LastIndexByte(clean, '/')
	parentPath, base := clean[:split], clean[split+1:]
	if parentPath == "" {
		parentPath = "/"
	}
	entry, err := f.lookup(parentPath, true)
	return entry, base, err
}

func (f *FS) syncMetadata(ctx context.Context) error {
	return f.storage.SyncMetadata(ctx)
}
