// Package cache implements an optional SSD-backed cache for compressed chunks.
package cache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

type Cache struct {
	root     string
	maxBytes int64
	mu       sync.Mutex
	items    map[string]*list.Element
	lru      list.List
	bytes    int64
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
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create cache root: %w", err)
	}
	return &Cache{root: root, maxBytes: maxBytes, items: make(map[string]*list.Element)}, nil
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

func (c *Cache) Put(ctx context.Context, key string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if int64(len(data)) > c.maxBytes {
		return nil
	}
	name := c.filename(key)
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(name), ".gzipfs-cache-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, name); err != nil {
		return err
	}
	c.mu.Lock()
	c.touchLocked(key, int64(len(data)))
	c.evictLocked()
	c.mu.Unlock()
	return nil
}

func (c *Cache) Remove(key string) error {
	err := os.Remove(c.filename(key))
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	c.mu.Lock()
	if element := c.items[key]; element != nil {
		c.bytes -= element.Value.(item).size
		c.lru.Remove(element)
		delete(c.items, key)
	}
	c.mu.Unlock()
	return err
}

func (c *Cache) filename(key string) string {
	digest := sha256.Sum256([]byte(key))
	name := hex.EncodeToString(digest[:])
	return filepath.Join(c.root, name[:2], name[2:4], name)
}

func (c *Cache) touchLocked(key string, size int64) {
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
		_ = os.Remove(c.filename(value.key))
		c.bytes -= value.size
		delete(c.items, value.key)
		c.lru.Remove(element)
	}
}
