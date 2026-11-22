// Package backend provides object storage for content-addressed chunks.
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
	"time"
)

var ErrNotFound = errors.New("backend object not found")

// ErrNotSupported means an optional backend capability is unavailable. Import
// callers may fall back to streaming Put; an unsupported ImportFile must not
// publish an object before returning this error.
var ErrNotSupported = errors.New("backend operation not supported")

// ErrExists means an immutable import found an already published object.
// Callers must inspect its stored representation rather than overwrite it.
var ErrExists = errors.New("backend object already exists")

// FileOpener optionally opens an immutable local object with a read-only fd.
// The caller owns and closes the fd. Unsupported backends return ErrNotSupported
// immediately, without fetching the object. An open fd survives unlink/eviction.
type FileOpener interface {
	OpenFile(ctx context.Context, key string) (*os.File, error)
}

// FileImporter optionally commits a complete immutable local file without
// copying its data. The source inode must remain immutable even after return:
// an implementation may share it with the object. Closing or unlinking the
// source pathname is allowed. A successful import is durable and survives it.
type FileImporter interface {
	ImportFile(ctx context.Context, key string, source *os.File, size int64) error
}

// ImmutablePutter atomically publishes an absent object, returning ErrExists
// without replacing a concurrent writer's representation. Mutable metadata
// continues using Backend.Put. The reader must be consumed before return;
// callers may then reuse its backing buffer.
type ImmutablePutter interface {
	PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error
}

// Object describes one backend key.
type Object struct {
	Key     string
	Size    int64
	ModTime time.Time
	ETag    string
}

// Backend is the storage contract shared by local and object-storage
// implementations. The namespace currently persists through its own meta.Engine.
// Put consumes its reader before returning; it must not retain caller buffers.
// Get returns a reader owned and closed by the caller. List uses lexical key
// prefixes, not directory names.
type Backend interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Stat(ctx context.Context, key string) (Object, error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]Object, error)
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

type contextReadCloser struct {
	contextReader
	closer io.Closer
}

func (r *contextReadCloser) Close() error { return r.closer.Close() }

// copyObject uses bounded copying and leaves input ownership with the caller.
func copyObject(ctx context.Context, w io.Writer, r io.Reader, size int64) error {
	written, err := io.Copy(w, contextReader{ctx: ctx, reader: r})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if size >= 0 && written != size {
		return fmt.Errorf("backend object size mismatch: wrote=%d expected=%d", written, size)
	}
	return nil
}

func validateObjectPrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	_, err := cleanKey(strings.TrimSuffix(prefix, "/"))
	return err
}

func cleanKey(key string) (string, error) {
	if key == "" || strings.HasPrefix(key, "/") || strings.ContainsAny(key, "\\\x00") || filepath.VolumeName(key) != "" {
		return "", errors.New("backend key must be a relative non-empty slash path")
	}
	clean := path.Clean(key)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("invalid backend key %q", key)
	}
	return clean, nil
}

// Prefix returns a backend view that prefixes every key. It is useful for
// sharing a bucket or local root between several compactfs instances.
type Prefix struct {
	Base   Backend
	Prefix string
}

func (p Prefix) StorageIdentity() string {
	if provider, ok := p.Base.(interface{ StorageIdentity() string }); ok {
		if base := provider.StorageIdentity(); base != "" {
			return base + "/prefix:" + p.Prefix
		}
	}
	return ""
}

func (p Prefix) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return p.Base.Put(ctx, p.key(key), r, size)
}

func (p Prefix) ImportFile(ctx context.Context, key string, source *os.File, size int64) error {
	if importer, ok := p.Base.(FileImporter); ok {
		return importer.ImportFile(ctx, p.key(key), source, size)
	}
	return ErrNotSupported
}

func (p Prefix) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if putter, ok := p.Base.(ImmutablePutter); ok {
		return putter.PutImmutable(ctx, p.key(key), r, size)
	}
	return ErrNotSupported
}

func (p Prefix) AcquireOwner(ctx context.Context, key string) (OwnerLease, error) {
	if owners, ok := p.Base.(ImmutableOwnerStore); ok {
		return owners.AcquireOwner(ctx, p.key(key))
	}
	return OwnerLease{}, ErrNotSupported
}

func (p Prefix) ReleaseOwner(ctx context.Context, key string, lease OwnerLease) error {
	if owners, ok := p.Base.(ImmutableOwnerStore); ok {
		return owners.ReleaseOwner(ctx, p.key(key), lease)
	}
	return fmt.Errorf("%w: %w", ErrNotSupported, ErrOwnerLost)
}

func (p Prefix) InspectOwner(ctx context.Context, key string) (OwnerMarker, error) {
	if owners, ok := p.Base.(ImmutableOwnerMaintenance); ok {
		return owners.InspectOwner(ctx, p.key(key))
	}
	return OwnerMarker{}, ErrNotSupported
}

func (p Prefix) RemoveOwnerIfUnchanged(ctx context.Context, key string, observed OwnerMarker) error {
	if owners, ok := p.Base.(ImmutableOwnerMaintenance); ok {
		return owners.RemoveOwnerIfUnchanged(ctx, p.key(key), observed)
	}
	return ErrNotSupported
}

func (p Prefix) ProbeOwnerCleanup(ctx context.Context, namespace string) error {
	if prober, ok := p.Base.(OwnerCleanupProber); ok {
		return prober.ProbeOwnerCleanup(ctx, p.key(namespace))
	}
	return ErrNotSupported
}

func (p Prefix) OpenFile(ctx context.Context, key string) (*os.File, error) {
	if opener, ok := p.Base.(FileOpener); ok {
		return opener.OpenFile(ctx, p.key(key))
	}
	return nil, ErrNotSupported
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
