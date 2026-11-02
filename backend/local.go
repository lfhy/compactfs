package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/lfhy/compactfs/utils"
)

// Local stores backend objects in a directory. Writes are staged in the same
// directory and atomically renamed, so readers never observe partial chunks.
type Local struct {
	Root        string
	directories sync.Map // directories whose complete ancestor chain is durable
}

func NewLocal(root string) (*Local, error) {
	if root == "" {
		return nil, errors.New("local backend root is empty")
	}
	if err := utils.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create local backend root: %w", err)
	}
	return &Local{Root: root}, nil
}

func (b *Local) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, false)
}

func (b *Local) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, true)
}

func (b *Local) put(ctx context.Context, key string, r io.Reader, size int64, immutable bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	directory, err := b.objectDirectory(name)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(directory, ".compactfs-put-*")
	if err != nil {
		return fmt.Errorf("create object temporary file: %w", err)
	}
	tmpName := tmp.Name()
	clean := true
	defer func() {
		_ = tmp.Close()
		if clean {
			_ = os.Remove(tmpName)
		}
	}()

	written, err := io.Copy(tmp, r)
	if err != nil {
		return fmt.Errorf("write object %q: %w", key, err)
	}
	if size >= 0 && written != size {
		return fmt.Errorf("object %q size mismatch: wrote=%d expected=%d", key, written, size)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync object %q: %w", key, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close object %q: %w", key, err)
	}
	if immutable {
		if err := os.Link(tmpName, name); errors.Is(err, os.ErrExist) {
			if err := utils.SyncDir(directory); err != nil {
				return err
			}
			return ErrExists
		} else if err != nil {
			if unsupportedLink(err) {
				return fmt.Errorf("%w: %v", ErrNotSupported, err)
			}
			return fmt.Errorf("publish object %q: %w", key, err)
		}
		if err := os.Remove(tmpName); err != nil {
			return err
		}
	} else if err := os.Rename(tmpName, name); err != nil {
		return fmt.Errorf("commit object %q: %w", key, err)
	}
	clean = false
	return utils.SyncDir(directory)
}

// ImportFile hard-links an immutable open file when both paths share a
// filesystem. Linux publishes directly from the descriptor; other systems
// validate a temporary pathname link against the fd before publication.
// Unsupported or unlinked sources fall back to streaming in the chunk store.
func (b *Local) ImportFile(ctx context.Context, key string, source *os.File, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := source.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != size {
		return errors.New("import source must be a regular file of the expected size")
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	directory, err := b.objectDirectory(name)
	if err != nil {
		return err
	}
	if err := source.Sync(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if handled, linkErr := linkOpenFile(source, name); handled {
		if linkErr != nil && !errors.Is(linkErr, os.ErrExist) {
			return linkErr
		}
		if err := utils.SyncDir(directory); err != nil {
			return err
		}
		if linkErr != nil {
			return ErrExists
		}
		return nil
	}
	tmp, err := os.CreateTemp(directory, ".compactfs-import-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	defer os.Remove(tmpName)
	if err := os.Remove(tmpName); err != nil {
		return err
	}
	if err := os.Link(source.Name(), tmpName); err != nil {
		if unsupportedLink(err) || errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %v", ErrNotSupported, err)
		}
		return err
	}
	linked, err := os.Lstat(tmpName)
	if err != nil {
		return err
	}
	if !os.SameFile(info, linked) {
		return fmt.Errorf("%w: import source pathname changed", ErrNotSupported)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Link rather than rename avoids replacing an existing compressed object
	// if another writer won the content-addressed publication race.
	if err := os.Link(tmpName, name); errors.Is(err, os.ErrExist) {
		if err := utils.SyncDir(directory); err != nil {
			return err
		}
		return ErrExists
	} else if err != nil {
		return err
	}
	if err := os.Remove(tmpName); err != nil {
		return err
	}
	return utils.SyncDir(directory)
}

func unsupportedLink(err error) bool {
	return errors.Is(err, syscall.EXDEV) || errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EMLINK)
}

func (b *Local) objectDirectory(name string) (string, error) {
	directory := filepath.Dir(name)
	if _, durable := b.directories.Load(directory); durable {
		return directory, nil
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return "", fmt.Errorf("create object directory: %w", err)
	}
	// Another writer may have created a shard without having synced its
	// parent yet. Only a completed ancestor sync makes it safe to cache.
	for current := directory; ; current = filepath.Dir(current) {
		if err := utils.SyncDir(current); err != nil {
			return "", err
		}
		if current == filepath.Clean(b.Root) || current == filepath.Dir(current) {
			break
		}
	}
	b.directories.Store(directory, struct{}{})
	return directory, nil
}

func (b *Local) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return b.OpenFile(ctx, key)
}

func (b *Local) OpenFile(ctx context.Context, key string) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name, err := b.filename(key)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("open object %q: %w", key, err)
	}
	return f, nil
}

func (b *Local) Stat(ctx context.Context, key string) (Object, error) {
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	name, err := b.filename(key)
	if err != nil {
		return Object{}, err
	}
	info, err := os.Stat(name)
	if errors.Is(err, os.ErrNotExist) {
		return Object{}, ErrNotFound
	}
	if err != nil {
		return Object{}, fmt.Errorf("stat object %q: %w", key, err)
	}
	return Object{Key: key, Size: info.Size(), ModTime: info.ModTime()}, nil
}

func (b *Local) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	if err := os.Remove(name); errors.Is(err, os.ErrNotExist) {
		return ErrNotFound
	} else if err != nil {
		return fmt.Errorf("delete object %q: %w", key, err)
	}
	return nil
}

func (b *Local) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cleanPrefix := ""
	if prefix != "" {
		var err error
		cleanPrefix, err = cleanKey(prefix)
		if err != nil {
			return nil, err
		}
	}
	root := b.Root
	if cleanPrefix != "" {
		root = filepath.Join(root, filepath.FromSlash(cleanPrefix))
	}
	objects := make([]Object, 0)
	err := filepath.WalkDir(root, func(name string, entry os.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && name == root {
				return nil
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		key, err := filepath.Rel(b.Root, name)
		if err != nil {
			return err
		}
		objects = append(objects, Object{Key: filepath.ToSlash(key), Size: info.Size(), ModTime: info.ModTime()})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return objects, nil
}

func (b *Local) filename(key string) (string, error) {
	clean, err := cleanKey(key)
	if err != nil {
		return "", err
	}
	return filepath.Join(b.Root, filepath.FromSlash(clean)), nil
}

func cleanKey(key string) (string, error) {
	if key == "" || strings.HasPrefix(key, "/") {
		return "", errors.New("backend key must be a relative non-empty path")
	}
	clean := path.Clean(key)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("invalid backend key %q", key)
	}
	return clean, nil
}

var _ Backend = (*Local)(nil)
