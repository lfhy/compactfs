package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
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

// ExternalLogicalVersion is the representation-insensitive direct-write
// token used only by the opt-in raw-first path. It includes inode metadata,
// xattrs and each chunk's logical raw identity, but intentionally omits the
// placement representation (codec, stored size and locator). A background
// compactor may therefore replace raw with gzip without invalidating a writer
// that is publishing a different window or extending EOF. Ordinary external
// and conditional metadata operations continue to use ExternalVersion.
const externalLogicalVersionPrefix = "compactfs-logical-v1:"

type externalLogicalVersionContextKey struct{}

// WithExternalLogicalVersion marks a server-side direct operation as using
// the representation-insensitive raw-first token. The marker is request
// scoped; it is never persisted or accepted from a client payload.
func WithExternalLogicalVersion(ctx context.Context) context.Context {
	return context.WithValue(ctx, externalLogicalVersionContextKey{}, true)
}

func externalLogicalVersionEnabled(ctx context.Context) bool {
	value, _ := ctx.Value(externalLogicalVersionContextKey{}).(bool)
	return value
}

func directExternalVersion(ctx context.Context, e meta.Entry) string {
	if externalLogicalVersionEnabled(ctx) {
		return ExternalLogicalVersion(e)
	}
	return ExternalVersion(e)
}

func ExternalLogicalVersion(e meta.Entry) string {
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
	type logicalRef struct {
		Hash     string
		RawSize  int64
		Manifest []byte `json:"manifest,omitempty"`
	}
	refs := make([]logicalRef, len(e.Chunks))
	for i, r := range e.Chunks {
		refs[i] = logicalRef{Hash: r.Hash, RawSize: r.RawSize, Manifest: []byte(r.Manifest)}
	}
	e.Chunks = nil
	e.Nlink = 0
	b, _ := json.Marshal(struct {
		Entry  meta.Entry
		Refs   []logicalRef
		Xattrs []xattr
	}{e, refs, xattrs})
	return externalLogicalVersionPrefix + chunk.Hash(b)
}

// ExternalVersionMatches accepts the strict token used by legacy direct
// writers and the explicit raw-first logical token. The token prefix prevents
// an old caller from accidentally widening its CAS comparison.
func ExternalVersionMatches(e meta.Entry, version string) bool {
	if strings.HasPrefix(version, externalLogicalVersionPrefix) {
		return ExternalLogicalVersion(e) == version
	}
	return ExternalVersion(e) == version
}

// ExternalVersionIsLogical reports whether version carries the private
// raw-first representation-insensitive token. It is used by prepared direct
// window CAS paths to apply the same narrow rule as scalar direct commits.
func ExternalVersionIsLogical(version string) bool {
	return strings.HasPrefix(version, externalLogicalVersionPrefix)
}

// ExternalLogicalChunkEqual compares the immutable logical content identity
// while ignoring only representation fields that a compactor is allowed to
// replace. It does not ignore hash, raw size or a CDC manifest.
func ExternalLogicalChunkEqual(a, b chunk.Ref) bool {
	return a.Hash == b.Hash && a.RawSize == b.RawSize && a.Manifest == b.Manifest
}

// sameExternalVersionImage reports whether e still carries version. When the
// caller retained the owned entry image that produced that version
// (snapshotVersion == version and snapshot), structural equality proves the
// answer without re-encoding the whole inode, whose cost grows with the chunk
// count. Any difference, such as a changed Nlink that ExternalVersion ignores,
// falls back to the canonical hash so the accepted set is never widened.
func sameExternalVersionImage(e meta.Entry, version, snapshotVersion string, snapshot meta.Entry) bool {
	return sameExternalVersionImageMode(e, version, snapshotVersion, snapshot, ExternalVersionIsLogical(version))
}

func sameExternalVersionImageMode(e meta.Entry, version, snapshotVersion string, snapshot meta.Entry, logical bool) bool {
	if version != "" && snapshotVersion == version && reflect.DeepEqual(e, snapshot) {
		return true
	}
	if logical {
		return ExternalVersionMatches(e, version)
	}
	return ExternalVersion(e) == version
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
	version := directExternalVersion(ctx, entry)
	f.directSnapshotVersion = version
	f.directSnapshotEntry = entry
	f.directSnapshotValid = true
	return entry, version, nil
}

// ExternalSnapshotForDirectCreatedWithVersion consumes the durable create
// barrier only when the same handle is still at the exact generation returned
// by a replicated CreateFile/Publish and has not been mutated. The create was
// already natively applied and synced, so re-running a fresh metadata Sync here
// adds no durability. Any write or explicit invalidation clears the marker and
// causes the caller to take the ordinary full ExternalSnapshotForDirect path.
func (f *File) ExternalSnapshotForDirectCreatedWithVersion(ctx context.Context) (meta.Entry, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return meta.Entry{}, "", false, os.ErrClosed
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	if err := ctx.Err(); err != nil {
		return meta.Entry{}, "", false, err
	}
	createdGeneration, ok := f.h.takeCreatedDirectSnapshot()
	if !ok || createdGeneration != f.h.dirtyGeneration.Load() || !f.h.syncSatisfied(true) {
		return meta.Entry{}, "", false, nil
	}
	entry, err := f.h.fs.namespace.Get(f.h.inode)
	if err != nil {
		return meta.Entry{}, "", false, err
	}
	if f.h.dirtyGeneration.Load() != createdGeneration || !f.h.syncSatisfied(true) {
		return meta.Entry{}, "", false, nil
	}
	version := directExternalVersion(ctx, entry)
	f.directSnapshotGeneration = createdGeneration
	f.directSnapshotVersion = version
	f.directSnapshotEntry = entry
	f.directSnapshotValid = true
	return entry, version, true, nil
}

type ExternalChunk struct {
	Index int
	Ref   chunk.Ref
}

// ErrPreparedExternalUnsupported reports that a direct single-window mapping
// must use the ordinary CommitExternal paths instead of an ordered range plan.
// History keeps its own durable Update/Sync pairs, so it is never batched here.
var ErrPreparedExternalUnsupported = errors.New("prepared external mapping is not supported on this file")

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
	return f.commitExternal(ctx, size, patches, expires, nil, false, version, true, func(e meta.Entry) bool {
		return ExternalVersion(e) == version
	})
}

// CommitExternalBeforeAdmitted adds an ownership check evaluated inside the
// strict metadata engine's common authority gate.
func (f *File) CommitExternalBeforeAdmitted(ctx context.Context, version string, size int64, patches []ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	return f.commitExternal(ctx, size, patches, expires, admit, false, version, true, func(e meta.Entry) bool {
		return ExternalVersion(e) == version
	})
}

// CommitExternalDirectBeforeAdmitted consumes only the proof established by
// ExternalSnapshotForDirect. If the generation or version changed, it falls
// back to the generic independent pre-drain rather than skipping durability.
func (f *File) CommitExternalDirectBeforeAdmitted(ctx context.Context, version string, size int64, patches []ExternalChunk, expires time.Time, admit meta.CommitAdmission) (meta.Entry, error) {
	return f.commitExternal(ctx, size, patches, expires, admit, true, version, true, func(e meta.Entry) bool {
		return ExternalVersionMatches(e, version)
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
	logical := direct && strings.HasPrefix(version, externalLogicalVersionPrefix)
	return f.commitExternal(ctx, size, []ExternalChunk{patch}, expires, admit, direct, version, false, func(e meta.Entry) bool {
		if e.Size != size {
			return false
		}
		var current chunk.Ref
		if patch.Index < len(e.Chunks) {
			current = e.Chunks[patch.Index]
		}
		return current == previous || logical && ExternalLogicalChunkEqual(current, previous)
	})
}

// PreparedExternalCommit is one direct single-window publication whose
// namespace command must apply at an exact Authority application sequence. It
// is created before an ordered Authority range so the pre-drain and validation
// happen outside the shared gate, then its payload is captured inside that range
// from the canonical placement record. The returned plan owns the file gate and
// the namespace mutation reservation until exactly one of Publish or Abort runs.
type PreparedExternalCommit struct {
	file *File
	fs   *FileSystem

	preparer *meta.ModificationPreparer
	size     int64
	previous chunk.Ref
	index    int
	window   bool
	expires  time.Time
	version  string
	admit    meta.CommitAdmission
	logical  bool
	// snapshot is the owned entry image that produced version. It is cleared
	// with the plan so a long-lived handle never retains a full chunk list.
	snapshotVersion string
	snapshot        meta.Entry

	mu   sync.Mutex
	done bool
	plan *meta.PreparedModification
}

// PrepareExternalDirectAdmitted validates and reserves one direct single-window
// mapping but does not build or propose it. window selects the in-EOF CAS form;
// otherwise the mapping may extend EOF, exactly like CommitExternalDirect.
// The caller must run BindWindow inside one ordered Authority range and then
// Publish after that whole range is durably applied. Scalars, history and every
// other adapter keep the ordinary CommitExternal* paths.
func (f *File) PrepareExternalDirectAdmitted(ctx context.Context, version string, size int64, previous chunk.Ref, index int, window bool, expires time.Time, admit meta.CommitAdmission) (*PreparedExternalCommit, error) {
	cs := int64(f.h.fs.ChunkSize())
	if index < 0 {
		return nil, syscall.EINVAL
	}
	if window {
		if size <= 0 || int64(index) > (size-1)/cs {
			return nil, syscall.EINVAL
		}
	} else if size < 0 || int64(index) > size/cs {
		return nil, syscall.EINVAL
	}
	if f.h.fs.history != nil || f.h.fs.reclaim != nil {
		return nil, ErrPreparedExternalUnsupported
	}
	f.mu.Lock()
	lockedFile := true
	f.h.opMu.Lock()
	lockedHandle := true
	release := func() {
		if lockedHandle {
			f.h.opMu.Unlock()
		}
		if lockedFile {
			f.mu.Unlock()
		}
	}
	if f.closed {
		release()
		return nil, os.ErrClosed
	}
	fs := f.h.fs
	if err := fs.checkFileSize(size); err != nil {
		release()
		return nil, err
	}
	// The direct proof is single-use. A durable Create or unrelated Sync never
	// substitutes for this pre-drain boundary.
	drain := f.directSnapshotValid &&
		f.directSnapshotVersion == version &&
		f.directSnapshotGeneration == f.h.dirtyGeneration.Load() &&
		f.h.syncSatisfied(true)
	snapshotVersion, snapshot := f.directSnapshotVersion, f.directSnapshotEntry
	f.directSnapshotValid = false
	f.directSnapshotEntry = meta.Entry{}
	if !drain {
		f.h.invalidateDurability()
		if err := f.sync(ctx, true); err != nil {
			release()
			return nil, err
		}
	}
	current, err := fs.namespace.Get(f.h.inode)
	if err != nil {
		release()
		return nil, err
	}
	if window {
		// Window publication keeps the scalar CAS: unchanged size plus the
		// exact expected chunk. The whole-inode version is not a window
		// precondition, so another session may map a different window.
		if current.Size != size {
			release()
			return nil, errors.New("external file version conflict")
		}
		var existing chunk.Ref
		if index < len(current.Chunks) {
			existing = current.Chunks[index]
		}
		if existing != previous {
			release()
			return nil, errors.New("external file version conflict")
		}
	} else {
		// EOF-extending publication keeps the scalar whole-inode version CAS.
		if !sameExternalVersionImageMode(current, version, snapshotVersion, snapshot, ExternalVersionIsLogical(version)) {
			release()
			return nil, errors.New("external file version conflict")
		}
		if size < current.Size {
			release()
			return nil, errors.New("external write cannot truncate")
		}
	}
	if admit != nil && !implementsCommitAdmission(fs.namespace.Store().Engine) {
		release()
		return nil, errors.New("metadata engine cannot enforce external ownership admission")
	}
	if err := fs.quota.Set(f.h.inode, size); err != nil {
		release()
		return nil, err
	}
	preparer, err := fs.namespace.BeginPreparedModification(ctx)
	if err != nil {
		fs.reconcileQuota()
		release()
		return nil, err
	}
	lockedFile, lockedHandle = false, false
	return &PreparedExternalCommit{
		file: f, fs: fs, preparer: preparer, size: size, previous: previous,
		index: index, window: window, expires: expires, version: version, admit: admit,
		logical:         ExternalVersionIsLogical(version),
		snapshotVersion: snapshotVersion, snapshot: snapshot,
	}, nil
}

// Payload returns the prepared namespace command built by BindWindow. It is
// borrowed until Publish or Abort and must be applied at Sequence.
func (p *PreparedExternalCommit) Payload() []byte {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.plan == nil {
		return nil
	}
	return p.plan.Payload()
}

// Sequence reports the exact Authority application sequence bound by
// BindWindow, or zero before it runs.
func (p *PreparedExternalCommit) Sequence() uint64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.plan == nil {
		return 0
	}
	return p.plan.Sequence()
}

// BindWindow captures the namespace payload for the canonical reference chosen
// by the ordered range plan that called it. It must run while that range holds
// the shared Authority gate: it only reads and encodes native metadata. The
// plan binds exactSequence as its own application sequence.
func (p *PreparedExternalCommit) BindWindow(ctx context.Context, reference chunk.Ref, exactSequence uint64) error {
	if p == nil {
		return meta.ErrPreparedModificationConsumed
	}
	p.mu.Lock()
	if p.done || p.plan != nil {
		p.mu.Unlock()
		return meta.ErrPreparedModificationConsumed
	}
	p.mu.Unlock()
	cs := int64(p.fs.ChunkSize())
	if reference.RawSize != min(cs, p.size-int64(p.index)*cs) ||
		reference.Codec == chunk.StagedCodec || chunk.ValidateHash(reference.Hash) != nil ||
		reference.RawSize < 1 || reference.RawSize > cs {
		return errors.New("invalid external reference")
	}
	if _, err := chunk.LeafRefs(reference); err != nil {
		return err
	}
	change := func(e *meta.Entry) error {
		if !p.expires.IsZero() && !time.Now().Before(p.expires) {
			return syscall.ESTALE
		}
		var current chunk.Ref
		if p.index < len(e.Chunks) {
			current = e.Chunks[p.index]
		}
		if p.window {
			if e.Size != p.size || current != p.previous {
				return errors.New("external file version conflict")
			}
		} else {
			if !sameExternalVersionImageMode(*e, p.version, p.snapshotVersion, p.snapshot, p.logical) {
				return errors.New("external file version conflict")
			}
			if p.size < e.Size {
				return errors.New("external write cannot truncate")
			}
		}
		count := int((p.size + cs - 1) / cs)
		if count > len(e.Chunks) {
			e.Chunks = append(e.Chunks, make([]chunk.Ref, count-len(e.Chunks))...)
		}
		e.Chunks[p.index] = reference
		e.Size = p.size
		e.ModTime = time.Now().UTC()
		e.ChangeTime = e.ModTime
		return nil
	}
	plan, err := p.preparer.Prepare(ctx, p.file.h.inode, p.admit, change)
	if err != nil {
		p.mu.Lock()
		p.done = true
		p.mu.Unlock()
		p.abortLocked()
		return err
	}
	if err := plan.Bind(exactSequence); err != nil {
		plan.Abort()
		p.mu.Lock()
		p.done = true
		p.mu.Unlock()
		p.abortLocked()
		return err
	}
	p.mu.Lock()
	p.plan = plan
	p.mu.Unlock()
	return nil
}

// Publish installs the prepared RAM image after the complete ordered range has
// durably applied this plan's exact sequence, then completes the file handle's
// post-publication durability bookkeeping. A mapped command whose local RAM
// publication or post-publication sync fails is indeterminate.
func (p *PreparedExternalCommit) Publish(ctx context.Context, exactSequence uint64) error {
	return p.publish(ctx, exactSequence, nil)
}

// PublishCommitted is the exact-range form of Publish. proof may authorize
// skipping only the duplicate post-publication fresh read and native metadata
// Sync after this plan's namespace command has already applied and synced in
// the ordered range. Every absent, foreign, stale, revoked or scalar proof runs
// the original SyncMetadata path. Pending orphan reaping also keeps that path.
// The caller retains ownership of proof and must revoke it at the operation
// boundary.
func (p *PreparedExternalCommit) PublishCommitted(ctx context.Context, exactSequence uint64, proof meta.PostCommitRangeProof) error {
	return p.publish(ctx, exactSequence, proof)
}

func (p *PreparedExternalCommit) publish(ctx context.Context, exactSequence uint64, proof meta.PostCommitRangeProof) error {
	if p == nil {
		return meta.ErrPreparedModificationConsumed
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return meta.ErrPreparedModificationConsumed
	}
	plan := p.plan
	if plan == nil {
		p.mu.Unlock()
		return meta.ErrPreparedModificationUnbound
	}
	p.done = true
	p.mu.Unlock()
	f := p.file
	defer f.h.opMu.Unlock()
	defer f.mu.Unlock()
	defer func() {
		if recovered := recover(); recovered != nil {
			p.fs.namespace.EnterRecovery()
			panic(recovered)
		}
	}()
	if err := plan.Publish(exactSequence); err != nil {
		p.fs.reconcileQuota()
		return err
	}
	// Drain happened before the comparison, so no dirty raw/job owner survives.
	// Clean raw remains content-addressed; replacing refs cannot serve old bytes.
	if p.fs.staging != nil {
		state := p.fs.stagedFile(f.h.inode)
		state.mu.Lock()
		state.loaded = false
		state.mu.Unlock()
	}
	f.h.mu.Lock()
	f.h.entryLoaded = false
	f.h.mu.Unlock()
	f.h.markDirty()
	generation := f.h.dirtyGeneration.Load()
	err := p.confirmOrSyncMetadata(ctx, proof, exactSequence)
	if err == nil {
		f.h.markDurableAt(generation, true)
	}
	return err
}

// confirmOrSyncMetadata consumes at most one exact range proof. It never treats
// a stale proof as a sync error and never treats a proof-confirmation error as
// permission to retry through a weaker path.
func (p *PreparedExternalCommit) confirmOrSyncMetadata(ctx context.Context, proof meta.PostCommitRangeProof, exactSequence uint64) error {
	if proof != nil && !p.fs.orphansPending.Load() {
		if syncer, ok := p.fs.namespace.Store().Engine.(meta.PostCommitRangeSyncer); ok {
			used, err := syncer.ConfirmPostCommitRange(ctx, proof, exactSequence)
			if used || err != nil {
				proof.Revoke()
				return err
			}
		}
	}
	if proof != nil {
		proof.Revoke()
	}
	return p.fs.SyncMetadata(ctx)
}

// Abort releases the namespace reservation, file gate and quota adjustment when
// the range did not publish this mapping. It is idempotent.
func (p *PreparedExternalCommit) Abort() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return
	}
	p.done = true
	plan := p.plan
	p.mu.Unlock()
	if plan != nil {
		plan.Abort()
	}
	p.abortLocked()
}

func (p *PreparedExternalCommit) abortLocked() {
	p.preparer.Abort()
	p.fs.reconcileQuota()
	p.file.h.opMu.Unlock()
	p.file.mu.Unlock()
}

func (f *File) commitExternal(ctx context.Context, size int64, patches []ExternalChunk, expires time.Time, admit meta.CommitAdmission, direct bool, version string, versionMatch bool, matches func(meta.Entry) bool) (meta.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return meta.Entry{}, os.ErrClosed
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	// 外部映射可以绕开本机去重与引用保护，因此私有回收模式需拒绝。
	if f.h.fs.reclaim != nil {
		return meta.Entry{}, ErrPreparedExternalUnsupported
	}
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
	snapshotVersion, snapshot := f.directSnapshotVersion, f.directSnapshotEntry
	f.directSnapshotValid = false
	f.directSnapshotEntry = meta.Entry{}
	// The retained image is only an accelerator for the version comparison; the
	// canonical hash still runs whenever it does not match exactly.
	match := matches
	if versionMatch && direct && version != "" {
		match = func(e meta.Entry) bool { return sameExternalVersionImage(e, version, snapshotVersion, snapshot) }
	}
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
	if !match(current) {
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
			if !match(*e) {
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
