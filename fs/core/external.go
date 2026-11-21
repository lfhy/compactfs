package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"sort"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// ExternalVersion identifies the complete durable inode state, including CDC
// manifests which Ref's ordinary JSON representation deliberately omits.
func ExternalVersion(e meta.Entry) string {
	type xattr struct {
		Name  []byte
		Value []byte
	}
	names := make([]string, 0, len(e.Xattrs))
	for name := range e.Xattrs {
		names = append(names, name)
	}
	sort.Strings(names)
	xattrs := make([]xattr, 0, len(names))
	for _, name := range names {
		xattrs = append(xattrs, xattr{[]byte(name), e.Xattrs[name]})
	}
	type ref struct {
		chunk.Ref
		Manifest []byte `json:"manifest,omitempty"`
	}
	refs := make([]ref, len(e.Chunks))
	for i, r := range e.Chunks {
		refs[i] = ref{r, []byte(r.Manifest)}
	}
	e.Chunks = nil
	e.Nlink = 0 // derived topology is not part of a durable data version
	b, _ := json.Marshal(struct {
		Entry  meta.Entry
		Refs   []ref
		Xattrs []xattr
	}{e, refs, xattrs})
	return chunk.Hash(b)
}

// ExternalSnapshot drains local mutable data before exposing immutable refs.
// The network service must hold its inode gate across snapshot/lease creation.
func (f *File) ExternalSnapshot(ctx context.Context) (meta.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return meta.Entry{}, os.ErrClosed
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	if err := f.sync(ctx, true); err != nil {
		return meta.Entry{}, err
	}
	return f.h.fs.namespace.Get(f.h.inode)
}

type ExternalChunk struct {
	Index int
	Ref   chunk.Ref
}

// CommitExternal publishes verified immutable refs under a version comparison.
// The caller owns upload leases and checks durable receipts before calling it.
// This path confirms backend durability and never manufactures staged refs.
func (f *File) CommitExternal(ctx context.Context, version string, size int64, patches []ExternalChunk) (meta.Entry, error) {
	return f.CommitExternalBefore(ctx, version, size, patches, time.Time{})
}

// CommitExternalBefore additionally checks the upload deadline inside the
// mutation admission callback. An admitted transaction can finish after the
// deadline; a transaction waiting for admission cannot use an expired plan.
func (f *File) CommitExternalBefore(ctx context.Context, version string, size int64, patches []ExternalChunk, expires time.Time) (meta.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return meta.Entry{}, os.ErrClosed
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	if size < 0 || len(patches) == 0 || len(patches) > 4096 {
		return meta.Entry{}, errors.New("invalid external chunk patch")
	}
	fs := f.h.fs
	if err := fs.checkFileSize(size); err != nil {
		return meta.Entry{}, err
	}
	if err := f.sync(ctx, true); err != nil {
		return meta.Entry{}, err
	}
	current, err := fs.namespace.Get(f.h.inode)
	if err != nil {
		return meta.Entry{}, err
	}
	if ExternalVersion(current) != version {
		return meta.Entry{}, errors.New("external file version conflict")
	}
	if size < current.Size {
		return meta.Entry{}, errors.New("external write cannot truncate")
	}
	for _, p := range patches {
		if p.Index < 0 || int64(p.Index) > size/int64(fs.ChunkSize()) {
			return meta.Entry{}, errors.New("invalid external chunk index")
		}
		if p.Ref.Codec == chunk.StagedCodec || chunk.ValidateHash(p.Ref.Hash) != nil || p.Ref.RawSize < 1 || p.Ref.RawSize > int64(fs.ChunkSize()) {
			return meta.Entry{}, errors.New("invalid external reference")
		}
		if _, err := chunk.LeafRefs(p.Ref); err != nil {
			return meta.Entry{}, err
		}
	}
	if err := fs.quota.Set(f.h.inode, size); err != nil {
		return meta.Entry{}, err
	}
	publish := func() error {
		_, err := fs.namespace.Modify(ctx, f.h.inode, func(e *meta.Entry) error {
			if !expires.IsZero() && !time.Now().Before(expires) {
				return syscall.ESTALE
			}
			if ExternalVersion(*e) != version {
				return errors.New("external file version conflict")
			}
			count := int((size + int64(fs.ChunkSize()) - 1) / int64(fs.ChunkSize()))
			if count > len(e.Chunks) {
				e.Chunks = append(e.Chunks, make([]chunk.Ref, count-len(e.Chunks))...)
			}
			for _, p := range patches {
				if p.Index >= len(e.Chunks) {
					return errors.New("external chunk beyond EOF")
				}
				e.Chunks[p.Index] = p.Ref
			}
			e.Size = size
			e.ModTime = time.Now().UTC()
			e.ChangeTime = e.ModTime
			return nil
		})
		return err
	}
	if fs.history != nil {
		err = fs.mutateHistory(ctx, f.h.inode, "write", publish)
	} else {
		err = publish()
	}
	if err != nil {
		fs.quota.Reconcile(fs.namespace.Snapshot())
		return meta.Entry{}, err
	}
	// Drain happened before the comparison, so no dirty raw/job owner survives.
	// Clean raw remains content-addressed; replacing refs cannot serve old bytes.
	if fs.staging != nil {
		state := fs.stagedFile(f.h.inode)
		state.mu.Lock()
		state.loaded = false
		state.mu.Unlock()
	}
	f.h.mu.Lock()
	f.h.entryLoaded = false
	f.h.mu.Unlock()
	if err := fs.SyncMetadata(ctx); err != nil {
		return meta.Entry{}, err
	}
	return fs.namespace.Get(f.h.inode)
}

// StoredReference resolves a pre-existing representation after hash dedup. The
// existing codec is detected from stored bytes, never guessed from the encoder.
func (f *FileSystem) StoredReference(ctx context.Context, hash string, rawSize int64) (chunk.Ref, error) {
	return f.chunks.ExistingReference(ctx, hash, rawSize)
}

// VerifyStoredReference checks CDC's complete-window hash before metadata
// publication. Leaf data is bounded by the volume's fixed raw window.
func (f *FileSystem) VerifyStoredReference(ctx context.Context, ref chunk.Ref) error {
	var out bytes.Buffer
	err := f.chunks.Get(ctx, ref, &out)
	if err != nil {
		return err
	}
	if int64(out.Len()) != ref.RawSize || chunk.Hash(out.Bytes()) != ref.Hash {
		return errors.New("external reference integrity mismatch")
	}
	return nil
}
