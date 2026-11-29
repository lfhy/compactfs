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

// ExternalSnapshotForDirect establishes the explicit pre-drain proof consumed
// by the direct immutable publish path. It deliberately invalidates a prior
// durable mark first: a durable Create is not a substitute for this publish
// boundary. The proof is bound to the current handle generation and exact
// ExternalVersion, and is never used by generic CommitExternal callers.
func (f *File) ExternalSnapshotForDirect(ctx context.Context) (meta.Entry, error) {
	entry, _, err := f.ExternalSnapshotForDirectWithVersion(ctx)
	return entry, err
}

// ExternalSnapshotForDirectWithVersion establishes the direct immutable
// publish proof and returns the exact ExternalVersion computed for that same
// snapshot. Callers that build a direct plan can carry this value forward
// instead of hashing the unchanged entry a second time.
func (f *File) ExternalSnapshotForDirectWithVersion(ctx context.Context) (meta.Entry, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return meta.Entry{}, "", os.ErrClosed
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	f.directSnapshotValid = false
	f.h.invalidateDurability()
	if err := f.sync(ctx, true); err != nil {
		return meta.Entry{}, "", err
	}
	entry, err := f.h.fs.namespace.Get(f.h.inode)
	if err != nil {
		return meta.Entry{}, "", err
	}
	f.directSnapshotGeneration = f.h.dirtyGeneration.Load()
	version := ExternalVersion(entry)
	f.directSnapshotVersion = version
	f.directSnapshotValid = true
	return entry, version, nil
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
	return f.commitExternal(ctx, size, patches, expires, nil, false, version, func(e meta.Entry) bool {
		return ExternalVersion(e) == version
	})
}

// CommitExternalBeforeAdmitted adds an ownership check evaluated inside the
// strict metadata engine's common authority gate.
func (f *File) CommitExternalBeforeAdmitted(ctx context.Context, version string, size int64, patches []ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	return f.commitExternal(ctx, size, patches, expires, admit, false, version, func(e meta.Entry) bool {
		return ExternalVersion(e) == version
	})
}

// CommitExternalDirectBeforeAdmitted consumes only the proof established by
// ExternalSnapshotForDirect. If the generation or version changed, it falls
// back to the generic independent pre-drain rather than skipping durability.
func (f *File) CommitExternalDirectBeforeAdmitted(ctx context.Context, version string, size int64, patches []ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	return f.commitExternal(ctx, size, patches, expires, admit, true, version, func(e meta.Entry) bool {
		return ExternalVersion(e) == version
	})
}

// CommitExternalWindow replaces one existing logical window without changing
// EOF. Independent commits can change other windows while this plan uploads.
// The authority must coordinate exclusive operations (including truncate)
// against window leases; the comparison here is included in the transaction.
func (f *File) CommitExternalWindow(ctx context.Context, size int64, previous chunk.Ref, patch ExternalChunk, expires time.Time) (meta.Entry, error) {
	return f.CommitExternalWindowAdmitted(ctx, size, previous, patch, expires, nil)
}

// CommitExternalWindowAdmitted is CommitExternalWindow with an ownership check
// evaluated in the same serialized metadata transaction as the window CAS.
func (f *File) CommitExternalWindowAdmitted(ctx context.Context, size int64, previous chunk.Ref, patch ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	return f.commitExternalWindow(ctx, "", size, previous, patch, expires, admit, false)
}

// CommitExternalWindowDirectAdmitted consumes the explicit snapshot proof
// established by ExternalSnapshotForDirect for a direct immutable window.
func (f *File) CommitExternalWindowDirectAdmitted(ctx context.Context, version string, size int64, previous chunk.Ref, patch ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	return f.commitExternalWindow(ctx, version, size, previous, patch, expires, admit, true)
}

func (f *File) commitExternalWindow(ctx context.Context, version string, size int64, previous chunk.Ref, patch ExternalChunk, expires time.Time, admit meta.CommitAdmission, direct bool) (meta.Entry, error) {
	cs := int64(f.h.fs.ChunkSize())
	if size <= 0 || patch.Index < 0 || int64(patch.Index) > (size-1)/cs ||
		patch.Ref.RawSize != min(cs, size-int64(patch.Index)*cs) {
		return meta.Entry{}, syscall.EINVAL
	}
	return f.commitExternal(ctx, size, []ExternalChunk{patch}, expires, admit, direct, version, func(e meta.Entry) bool {
		if e.Size != size {
			return false
		}
		var current chunk.Ref
		if patch.Index < len(e.Chunks) {
			current = e.Chunks[patch.Index]
		}
		return current == previous
	})
}

func (f *File) commitExternal(ctx context.Context, size int64, patches []ExternalChunk, expires time.Time, admit meta.CommitAdmission, direct bool, version string, matches func(meta.Entry) bool) (meta.Entry, error) {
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
	// Generic external publication has an explicit pre-drain boundary. The
	// direct path may consume only the single-use proof established by
	// ExternalSnapshotForDirect; a durable Create or unrelated Sync never
	// satisfies this condition. Consume the proof on every commit attempt so a
	// failed or mismatched publication cannot be replayed without a fresh drain.
	useDirectSnapshot := direct && f.directSnapshotValid &&
		f.directSnapshotVersion == version &&
		f.directSnapshotGeneration == f.h.dirtyGeneration.Load() &&
		f.h.syncSatisfied(true)
	f.directSnapshotValid = false
	if !useDirectSnapshot {
		f.h.invalidateDurability()
		if err := f.sync(ctx, true); err != nil {
			return meta.Entry{}, err
		}
	}
	if admit != nil {
		if !implementsCommitAdmission(fs.namespace.Store().Engine) {
			return meta.Entry{}, errors.New("metadata engine cannot enforce external ownership admission")
		}
		ctx = meta.WithCommitAdmission(ctx, admit)
	}
	current, err := fs.namespace.Get(f.h.inode)
	if err != nil {
		return meta.Entry{}, err
	}
	if !matches(current) {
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
	// Borrow the mapping proposal only for its original post-publication
	// native Sync. History has its own Update/Sync pairs and keeps its whole
	// original path. This scope cannot authorize a later File.Sync or Close,
	// another RPC, or an ordinary exporter write.
	if fs.history == nil {
		if scoped, ok := fs.namespace.Store().Engine.(meta.PostCommitSyncer); ok {
			var finish func()
			ctx, finish = scoped.BeginPostCommitSync(ctx)
			defer finish()
		}
	}
	publish := func() error {
		_, err := fs.namespace.Modify(ctx, f.h.inode, func(e *meta.Entry) error {
			if !expires.IsZero() && !time.Now().Before(expires) {
				return syscall.ESTALE
			}
			if !matches(*e) {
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
		fs.reconcileQuota()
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
	// The external publish is a new mutation. Invalidate the previous
	// generation before the post-publish barrier; a failed barrier must leave
	// the handle requiring a retry rather than inheriting the preflush mark.
	f.h.markDirty()
	generation := f.h.dirtyGeneration.Load()
	if err := fs.SyncMetadata(ctx); err != nil {
		return meta.Entry{}, err
	}
	// CommitExternal has already flushed the uploaded immutable object and
	// completed the metadata durability barrier. Mark the shared handle so the
	// adapter's subsequent File.Sync(true)+Close pair does not repeat it.
	f.h.markDurableAt(generation, true)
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
