// Package backend stores immutable chunks and mutable metadata.
package backend

import (
	"context"
	"errors"
	"io"
	"strings"
	"time"
)

var ErrNotFound = errors.New("backend object not found")

// Object describes one backend key.
type Object struct {
	Key     string
	Size    int64
	ModTime time.Time
	ETag    string
}

// Backend is the storage contract shared by local and object-storage
// implementations. Metadata is stored through the same key space as chunks.
type Backend interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Stat(ctx context.Context, key string) (Object, error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]Object, error)
}

// Prefix returns a backend view that prefixes every key. It is useful for
// sharing a bucket or local root between several compactfs instances.
type Prefix struct {
	Base   Backend
	Prefix string
}

func (p Prefix) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return p.Base.Put(ctx, p.key(key), r, size)
}

func (p Prefix) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return p.Base.Get(ctx, p.key(key))
}

func (p Prefix) Stat(ctx context.Context, key string) (Object, error) {
	obj, err := p.Base.Stat(ctx, p.key(key))
	if err == nil {
		obj.Key = key
	}
	return obj, err
}

func (p Prefix) Delete(ctx context.Context, key string) error {
	return p.Base.Delete(ctx, p.key(key))
}

func (p Prefix) List(ctx context.Context, prefix string) ([]Object, error) {
	objects, err := p.Base.List(ctx, p.key(prefix))
	if err != nil {
		return nil, err
	}
	for i := range objects {
		if p.Prefix != "" {
			objects[i].Key = strings.TrimPrefix(objects[i].Key, p.Prefix+"/")
		}
	}
	return objects, nil
}

func (p Prefix) key(key string) string {
	if p.Prefix == "" {
		return key
	}
	return p.Prefix + "/" + key
}
