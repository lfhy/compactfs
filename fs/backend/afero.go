package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/spf13/afero"
)

const aferoTempPrefix = ".compactfs-put-"

// Afero stores objects in a caller-owned filesystem. The filesystem must provide
// atomic file Rename and meaningful file/directory Sync for durable storage.
// Use one Afero instance per root: publication is serialized within this instance,
// since afero.Fs has no portable cross-process rename-without-replacement API.
// The caller must not modify this root through another writer.
type Afero struct {
	fs   afero.Fs
	root string
	mu   sync.RWMutex
}

// NewAfero creates an object root without taking ownership of fs. Afero does not
// expose host file descriptors or close the supplied filesystem.
func NewAfero(fs afero.Fs, root string) (*Afero, error) {
	if fs == nil || root == "" {
		return nil, errors.New("afero backend requires a filesystem and root")
	}
	b := &Afero{fs: fs, root: filepath.Clean(root)}
	if err := b.mkdirAll(b.root); err != nil {
		return nil, fmt.Errorf("create afero backend root: %w", err)
	}
	return b, nil
}

func (b *Afero) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, false)
}

// PutImmutable preserves an existing object, including concurrent publications
// through this same backend instance.
func (b *Afero) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, true)
}

func (b *Afero) put(ctx context.Context, key string, r io.Reader, size int64, immutable bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	directory := filepath.Dir(name)
	b.mu.Lock()
	if err := b.mkdirAll(directory); err != nil {
		b.mu.Unlock()
		return err
	}
	tmp, err := afero.TempFile(b.fs, directory, aferoTempPrefix)
	b.mu.Unlock()
	if err != nil {
		return fmt.Errorf("create afero object temporary file: %w", err)
	}
	tmpName := tmp.Name()
	closed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		b.mu.Lock()
		_ = b.fs.Remove(tmpName)
		b.mu.Unlock()
	}()
	if err := copyObject(ctx, tmp, r, size); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync afero object: %w", err)
	}
	closed = true
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close afero object: %w", err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if immutable {
		if _, err := b.fs.Stat(name); err == nil {
			// A prior publication may have failed its directory sync.
			if err := b.syncDir(directory); err != nil {
				return err
			}
			return ErrExists
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := b.fs.Rename(tmpName, name); err != nil {
		return fmt.Errorf("publish afero object %q: %w", key, err)
	}
	return b.syncDir(directory)
}

func (b *Afero) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name, err := b.filename(key)
	if err != nil {
		return nil, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	f, err := b.fs.Open(name)
	if err != nil {
		return nil, aferoError(err)
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		return nil, ErrNotFound
	}
	// The returned reader owns this handle, but never the underlying Fs.
	return &contextReadCloser{contextReader: contextReader{ctx: ctx, reader: f}, closer: f}, nil
}

func (b *Afero) Stat(ctx context.Context, key string) (Object, error) {
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	name, err := b.filename(key)
	if err != nil {
		return Object{}, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	info, err := b.fs.Stat(name)
	if err != nil {
		return Object{}, aferoError(err)
	}
	if !info.Mode().IsRegular() {
		return Object{}, ErrNotFound
	}
	return Object{Key: key, Size: info.Size(), ModTime: info.ModTime()}, nil
}

func (b *Afero) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	info, err := b.fs.Stat(name)
	if err != nil {
		return aferoError(err)
	}
	if !info.Mode().IsRegular() {
		return ErrNotFound
	}
	if err := b.fs.Remove(name); err != nil {
		return aferoError(err)
	}
	return b.syncDir(filepath.Dir(name))
}

func (b *Afero) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateObjectPrefix(prefix); err != nil {
		return nil, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	objects := make([]Object, 0)
	err := afero.Walk(b.fs, b.root, func(name string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if strings.HasPrefix(info.Name(), aferoTempPrefix) || !info.Mode().IsRegular() {
			return nil
		}
		relative, err := filepath.Rel(b.root, name)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(relative)
		if strings.HasPrefix(key, prefix) {
			objects = append(objects, Object{Key: key, Size: info.Size(), ModTime: info.ModTime()})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	return objects, nil
}

func (b *Afero) filename(key string) (string, error) {
	clean, err := cleanKey(key)
	if err != nil {
		return "", err
	}
	for _, component := range strings.Split(clean, "/") {
		if strings.HasPrefix(component, aferoTempPrefix) {
			return "", errors.New("afero backend key uses a reserved temporary filename")
		}
	}
	return filepath.Join(b.root, filepath.FromSlash(clean)), nil
}

// mkdirAll syncs the complete ancestor chain, including pre-existing ancestors:
// another creator may have returned before persisting its directory entries.
func (b *Afero) mkdirAll(name string) error {
	if err := b.fs.MkdirAll(name, 0o755); err != nil {
		return err
	}
	for current := name; ; current = filepath.Dir(current) {
		if err := b.syncDir(current); err != nil {
			return err
		}
		if filepath.Dir(current) == current {
			return nil
		}
	}
}

func (b *Afero) syncDir(name string) error {
	dir, err := b.fs.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func aferoError(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	}
	return err
}

var _ Backend = (*Afero)(nil)
var _ ImmutablePutter = (*Afero)(nil)
