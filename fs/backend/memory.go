package backend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

// Memory is a concurrency-safe backend used by tests and small embedded
// deployments.
type Memory struct {
	mu      sync.RWMutex
	objects map[string]memoryObject
}

type memoryObject struct {
	data    []byte
	modTime time.Time
}

func NewMemory() *Memory { return &Memory{objects: make(map[string]memoryObject)} }

// PutImmutable publishes one representation under the same lock as Put/Delete.
func (b *Memory) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := io.ReadAll(contextReader{ctx: ctx, reader: r})
	if err != nil {
		return err
	}
	if size >= 0 && int64(len(data)) != size {
		return errors.New("memory backend object size mismatch")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, exists := b.objects[key]; exists {
		return ErrExists
	}
	b.objects[key] = memoryObject{data: data, modTime: time.Now()}
	return nil
}

func (b *Memory) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if size >= 0 && int64(len(data)) != size {
		return errors.New("memory backend object size mismatch")
	}
	b.mu.Lock()
	b.objects[key] = memoryObject{data: append([]byte(nil), data...), modTime: time.Now()}
	b.mu.Unlock()
	return nil
}

func (b *Memory) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.RLock()
	obj, ok := b.objects[key]
	b.mu.RUnlock()
	if !ok {
		return nil, ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), obj.data...))), nil
}

func (b *Memory) Stat(ctx context.Context, key string) (Object, error) {
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	b.mu.RLock()
	obj, ok := b.objects[key]
	b.mu.RUnlock()
	if !ok {
		return Object{}, ErrNotFound
	}
	return Object{Key: key, Size: int64(len(obj.data)), ModTime: obj.modTime}, nil
}

func (b *Memory) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.objects[key]; !ok {
		return ErrNotFound
	}
	delete(b.objects, key)
	return nil
}

func (b *Memory) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	keys := make([]string, 0)
	for key := range b.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	objects := make([]Object, 0, len(keys))
	for _, key := range keys {
		obj := b.objects[key]
		objects = append(objects, Object{Key: key, Size: int64(len(obj.data)), ModTime: obj.modTime})
	}
	return objects, nil
}

var _ Backend = (*Memory)(nil)
