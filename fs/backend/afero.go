package backend

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/lfhy/compactfs/fs/cache"
	"github.com/spf13/afero"
)

const aferoTempPrefix = ".compactfs-put-"

// AferoOptions configures an optional bounded, local-disk object read cache.
// Zero values disable caching. This cache never acknowledges pending writes.
type AferoOptions struct {
	// Cache uses an existing cache and its capacity budget. The caller retains
	// ownership; do not also set CacheRoot or CacheBytes.
	Cache *cache.Cache
	// CacheRoot and CacheBytes create a local disk cache, independently of the
	// supplied afero.Fs. Both are required together; CacheBytes must be positive.
	// Keep the cache outside the source object root.
	CacheRoot  string
	CacheBytes int64
}

// Afero stores objects in a caller-owned filesystem. The filesystem must provide
// atomic file Rename and meaningful file/directory Sync for durable storage.
// Use one Afero instance per root: publication is serialized within this instance,
// since afero.Fs has no portable cross-process rename-without-replacement API.
// The caller must not modify this root through another writer.
type Afero struct {
	fs             afero.Fs
	root           string
	mu             sync.RWMutex
	cache          *cache.Cache
	cacheNamespace string
}

// NewAfero creates an object root without taking ownership of fs. Afero does not
// expose host file descriptors or close the supplied filesystem. At most one
// AferoOptions value is accepted; omitting it disables the object read cache.
func NewAfero(fs afero.Fs, root string, options ...AferoOptions) (*Afero, error) {
	if fs == nil || root == "" {
		return nil, errors.New("afero backend requires a filesystem and root")
	}
	if len(options) > 1 {
		return nil, errors.New("at most one AferoOptions value is allowed")
	}
	var config AferoOptions
	if len(options) == 1 {
		config = options[0]
	}
	if config.Cache != nil && (config.CacheRoot != "" || config.CacheBytes != 0) {
		return nil, errors.New("afero Cache cannot be combined with CacheRoot or CacheBytes")
	}
	if config.CacheRoot == "" && config.CacheBytes != 0 || config.CacheRoot != "" && config.CacheBytes <= 0 {
		return nil, errors.New("afero cache requires both CacheRoot and positive CacheBytes")
	}
	b := &Afero{fs: fs, root: filepath.Clean(root)}
	if err := b.mkdirAll(b.root); err != nil {
		return nil, fmt.Errorf("create afero backend root: %w", err)
	}
	b.cache = config.Cache
	if config.CacheRoot != "" {
		var err error
		b.cache, err = cache.New(config.CacheRoot, config.CacheBytes)
		if err != nil {
			return nil, fmt.Errorf("create afero object cache: %w", err)
		}
	}
	if b.cache != nil {
		// Instances may wrap distinct filesystems with identical Name/root values.
		// A fresh namespace also prevents stale entries after a crash between an
		// unsynced cache invalidation and a durable source-object replacement.
		b.cacheNamespace = "afero\x00" + rand.Text() + "\x00"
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
	if err := b.invalidateCache(name); err != nil {
		return err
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
	cacheKey := b.cacheNamespace + name
	if b.cache != nil {
		if cached, hit, err := b.cache.Open(ctx, cacheKey); err == nil && hit {
			return &contextReadCloser{contextReader: contextReader{ctx: ctx, reader: cached}, closer: cached}, nil
		}
	}
	f, size, err := b.openObject(name)
	if err != nil {
		return nil, err
	}
	if b.cache != nil {
		fillErr := b.cache.PutReader(ctx, cacheKey, contextReader{ctx: ctx, reader: f}, size)
		if err := ctx.Err(); err != nil {
			_ = f.Close()
			return nil, err
		}
		var cached *os.File
		var hit bool
		if fillErr == nil {
			cached, hit, _ = b.cache.Open(ctx, cacheKey)
		}
		if hit {
			if err := f.Close(); err != nil {
				_ = cached.Close()
				return nil, err
			}
			f = cached
		} else if offset, err := f.Seek(0, io.SeekStart); err != nil || offset != 0 {
			// A skipped, evicted or failed fill may have consumed the source.
			// Some afero implementations cannot rewind; reopen instead.
			if err := f.Close(); err != nil {
				return nil, err
			}
			f, _, err = b.openObject(name)
			if err != nil {
				return nil, err
			}
		}
	}
	// The returned reader owns this handle, but never the underlying Fs.
	return &contextReadCloser{contextReader: contextReader{ctx: ctx, reader: f}, closer: f}, nil
}

func (b *Afero) openObject(name string) (afero.File, int64, error) {
	f, err := b.fs.Open(name)
	if err != nil {
		return nil, 0, aferoError(err)
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		if err != nil {
			return nil, 0, err
		}
		return nil, 0, ErrNotFound
	}
	return f, info.Size(), nil
}

// Called with the publication lock held. A failed invalidation aborts the
// mutation, preserving the old source and preventing stale cache hits.
func (b *Afero) invalidateCache(name string) error {
	if b.cache == nil {
		return nil
	}
	if err := b.cache.Remove(b.cacheNamespace + name); err != nil {
		return fmt.Errorf("invalidate afero object cache: %w", err)
	}
	return nil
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
	if err := b.invalidateCache(name); err != nil {
		return err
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
