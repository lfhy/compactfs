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
)

// Local stores backend objects in a directory. Writes are staged in the same
// directory and atomically renamed, so readers never observe partial chunks.
type Local struct {
	Root string
}

func NewLocal(root string) (*Local, error) {
	if root == "" {
		return nil, errors.New("local backend root is empty")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create local backend root: %w", err)
	}
	return &Local{Root: root}, nil
}

func (b *Local) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	directory := filepath.Dir(name)
	_, directoryErr := os.Stat(directory)
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		return fmt.Errorf("create object directory: %w", err)
	}
	if errors.Is(directoryErr, os.ErrNotExist) {
		// Persist newly created shards before raw writeback pins can retire.
		for current := directory; ; current = filepath.Dir(current) {
			if err := syncLocalDirectory(current); err != nil {
				return err
			}
			if current == filepath.Clean(b.Root) || current == filepath.Dir(current) {
				break
			}
		}
	}
	tmp, err := os.CreateTemp(filepath.Dir(name), ".compactfs-put-*")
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
	if err := os.Rename(tmpName, name); err != nil {
		return fmt.Errorf("commit object %q: %w", key, err)
	}
	clean = false
	return syncLocalDirectory(directory)
}

func syncLocalDirectory(name string) error {
	dir, err := os.Open(name)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (b *Local) Get(ctx context.Context, key string) (io.ReadCloser, error) {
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
