// Package cache implements an optional SSD-backed cache for compressed chunks.
package cache

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Usage describes files currently present below a cache root.
type Usage struct {
	Bytes int64
	Files int64
}

type Cache struct {
	root     string
	maxBytes int64
	mu       sync.Mutex
	items    map[string]*list.Element
	lru      list.List
	bytes    int64
}

// Resize evicts only recoverable encoded objects; readers retain their own FD.
func (c *Cache) Resize(capacity int64) error {
	if capacity <= 0 {
		return errors.New("cache capacity must be positive")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maxBytes = capacity
	c.evictLocked()
	return nil
}

type item struct {
	key  string
	size int64
}

func New(root string, maxBytes int64) (*Cache, error) {
	if root == "" {
		return nil, errors.New("cache root is empty")
	}
	if maxBytes <= 0 {
		return nil, errors.New("cache size must be greater than zero")
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	root = absolute
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create cache root: %w", err)
	}
	c := &Cache{root: root, maxBytes: maxBytes, items: make(map[string]*list.Element)}
	// Include cold objects left by earlier mounts in capacity accounting.
	err = filepath.WalkDir(root, func(name string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if name == filepath.Join(root, "writeback") {
				return filepath.SkipDir
			}
			return nil
		}
		key := entry.Name()
		if len(key) != 64 || name != c.filenameDigest(key) {
			return nil
		}
		if _, err := hex.DecodeString(key); err != nil {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		c.items[key] = c.lru.PushFront(item{key: key, size: info.Size()})
		c.bytes += info.Size()
		return nil
	})
	if err != nil {
		return nil, err
	}
	c.evictLocked()
	return c, nil
}

// Usage returns a filesystem-backed usage snapshot. It scans the directory so
// the result remains correct after a process restart, when the in-memory LRU
// index has not been rebuilt yet.
func (c *Cache) Usage(ctx context.Context) (Usage, error) {
	if c == nil {
		return Usage{}, errors.New("cache is nil")
	}
	return UsagePath(ctx, c.root)
}

// UsagePath returns usage for a cache directory without opening it. A missing
// optional cache directory is reported as empty.
func UsagePath(ctx context.Context, root string) (Usage, error) {
	if root == "" {
		return Usage{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Usage{}, err
	}
	var usage Usage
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
		usage.Files++
		usage.Bytes += info.Size()
		return nil
	})
	return usage, err
}

func (c *Cache) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	name := c.filename(key)
	data, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	c.touchLocked(key, int64(len(data)))
	c.mu.Unlock()
	return data, true, nil
}

// Open returns an owned read-only fd to an immutable cached representation.
// Eviction may unlink its name after return without affecting this reader.
// A concurrent replacement likewise leaves the opened inode unchanged.
func (c *Cache) Open(ctx context.Context, key string) (*os.File, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	file, err := os.Open(c.filename(key))
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		if err == nil {
			err = errors.New("cached object is not a regular file")
		}
		return nil, false, err
	}
	c.touchLocked(key, info.Size())
	return file, true, nil
}

func (c *Cache) Put(ctx context.Context, key string, data []byte) error {
	return c.PutReader(ctx, key, bytes.NewReader(data), int64(len(data)))
}

// PutReader stores a complete immutable representation without requiring an
// additional whole-object byte buffer. The reader is consumed before return.
func (c *Cache) PutReader(ctx context.Context, key string, source io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if size < 0 {
		return errors.New("negative cache object size")
	}
	if size > c.maxBytes {
		return nil
	}
	name := c.filename(key)
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(name), ".compactfs-cache-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()
	bounded := &cacheCopyWriter{dst: tmp, limit: size}
	_, err = io.Copy(bounded, source)
	n := bounded.n
	if err != nil {
		return err
	}
	if n != size {
		return errors.New("cache object length mismatch")
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, name); err != nil {
		return err
	}
	c.mu.Lock()
	c.touchLocked(key, size)
	c.evictLocked()
	c.mu.Unlock()
	return nil
}

type cacheCopyWriter struct {
	dst      io.Writer
	limit, n int64
}

func (w *cacheCopyWriter) Write(data []byte) (int, error) {
	if int64(len(data)) > w.limit-w.n {
		return 0, errors.New("cache object exceeds declared size")
	}
	n, err := w.dst.Write(data)
	w.n += int64(n)
	return n, err
}

func (c *Cache) Remove(key string) error {
	err := os.Remove(c.filename(key))
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	c.mu.Lock()
	if element := c.items[cacheIndexKey(key)]; element != nil {
		c.bytes -= element.Value.(item).size
		c.lru.Remove(element)
		delete(c.items, cacheIndexKey(key))
	}
	c.mu.Unlock()
	return err
}

func (c *Cache) filename(key string) string {
	return c.filenameDigest(cacheIndexKey(key))
}

func cacheIndexKey(key string) string {
	digest := sha256.Sum256([]byte(key))
	return hex.EncodeToString(digest[:])
}

func (c *Cache) filenameDigest(name string) string {
	return filepath.Join(c.root, name[:2], name[2:4], name)
}

func (c *Cache) touchLocked(key string, size int64) {
	key = cacheIndexKey(key)
	if element := c.items[key]; element != nil {
		c.bytes -= element.Value.(item).size
		element.Value = item{key: key, size: size}
		c.bytes += size
		c.lru.MoveToFront(element)
		return
	}
	element := c.lru.PushFront(item{key: key, size: size})
	c.items[key] = element
	c.bytes += size
}

func (c *Cache) evictLocked() {
	for c.bytes > c.maxBytes && c.lru.Len() > 0 {
		element := c.lru.Back()
		value := element.Value.(item)
		_ = os.Remove(c.filenameDigest(value.key))
		c.bytes -= value.size
		delete(c.items, value.key)
		c.lru.Remove(element)
	}
}
