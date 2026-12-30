package core

import (
	"context"
	"errors"
	"os"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// MaxExternalDirectBatch bounds one ordered direct-publication batch.
const MaxExternalDirectBatch = meta.MaxPreparedModificationBatch

// ExternalDirectBatchItem describes one fixed-window mapping to prepare under a
// shared namespace mutation reservation. Every item must belong to the same
// FileSystem and a distinct inode.
type ExternalDirectBatchItem struct {
	File     *File
	Version  string
	Size     int64
	Previous chunk.Ref
	Index    int
	Window   bool
	Expires  time.Time
	Admit    meta.CommitAdmission
}

// DirectBatchItem constructs one batch item bound to this File. It performs no
// validation and takes no lock; PrepareExternalDirectBatchAdmitted owns both.
func (f *File) DirectBatchItem(version string, size int64, previous chunk.Ref, index int, window bool, expires time.Time, admit meta.CommitAdmission) ExternalDirectBatchItem {
	return ExternalDirectBatchItem{
		File: f, Version: version, Size: size, Previous: previous,
		Index: index, Window: window, Expires: expires, Admit: admit,
	}
}

type externalDirectBatchEntry struct {
	ExternalDirectBatchItem
	fs              *FileSystem
	order           int
	logical         bool
	snapshotVersion string
	snapshot        meta.Entry
}

// PreparedExternalCommitBatch owns K core file gates, one namespace mutation
// reservation and one native namespace command. BindWindows captures all K
// prospective images inside an ordered Authority range; Publish installs them
// only after that whole range durably applies the exact bound sequence.
type PreparedExternalCommitBatch struct {
	fs       *FileSystem
	entries  []externalDirectBatchEntry
	preparer *meta.ModificationPreparer

	mu   sync.Mutex
	done bool
	plan *meta.PreparedModificationBatch
}

// PrepareExternalDirectBatchAdmitted validates and reserves K direct
// single-window mappings without building the namespace command. File gates are
// acquired in stable inode order. The returned plan owns every gate, quota
// adjustment and the one namespace mutation reservation until Publish or Abort.
func PrepareExternalDirectBatchAdmitted(ctx context.Context, items []ExternalDirectBatchItem) (*PreparedExternalCommitBatch, error) {
	if len(items) < 1 || len(items) > MaxExternalDirectBatch {
		return nil, syscall.EINVAL
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var fs *FileSystem
	entries := make([]externalDirectBatchEntry, len(items))
	seenInode := make(map[uint64]struct{}, len(items))
	for index, item := range items {
		if item.File == nil || item.File.h == nil || item.File.h.fs == nil {
			return nil, syscall.EINVAL
		}
		if fs == nil {
			fs = item.File.h.fs
		} else if item.File.h.fs != fs {
			return nil, syscall.EINVAL
		}
		if _, duplicate := seenInode[item.File.h.inode]; duplicate {
			return nil, syscall.EINVAL
		}
		seenInode[item.File.h.inode] = struct{}{}
		cs := int64(fs.ChunkSize())
		if item.Index < 0 {
			return nil, syscall.EINVAL
		}
		if item.Window {
			if item.Size <= 0 || int64(item.Index) > (item.Size-1)/cs {
				return nil, syscall.EINVAL
			}
		} else if item.Size < 0 || int64(item.Index) > item.Size/cs {
			return nil, syscall.EINVAL
		}
		// 批量外部发布也必须经过与单项相同的保留根限制。
		if fs.history != nil || fs.reclaim != nil {
			return nil, ErrPreparedExternalUnsupported
		}
		entries[index] = externalDirectBatchEntry{ExternalDirectBatchItem: item, fs: fs, order: index, logical: ExternalVersionIsLogical(item.Version)}
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].File.h.inode < entries[j].File.h.inode
	})

	locked := 0
	quotaTouched := false
	release := func() {
		for index := locked - 1; index >= 0; index-- {
			entries[index].File.h.opMu.Unlock()
			entries[index].File.mu.Unlock()
		}
		locked = 0
		if quotaTouched {
			fs.reconcileQuota()
			quotaTouched = false
		}
	}
	for index := range entries {
		entry := &entries[index]
		entry.File.mu.Lock()
		entry.File.h.opMu.Lock()
		locked++
		if entry.File.closed {
			release()
			return nil, os.ErrClosed
		}
		if err := fs.checkFileSize(entry.Size); err != nil {
			release()
			return nil, err
		}
		drain := entry.File.directSnapshotValid &&
			entry.File.directSnapshotVersion == entry.Version &&
			entry.File.directSnapshotGeneration == entry.File.h.dirtyGeneration.Load() &&
			entry.File.h.syncSatisfied(true)
		entry.snapshotVersion, entry.snapshot = entry.File.directSnapshotVersion, entry.File.directSnapshotEntry
		entry.File.directSnapshotValid = false
		entry.File.directSnapshotEntry = meta.Entry{}
		if !drain {
			entry.File.h.invalidateDurability()
			if err := entry.File.sync(ctx, true); err != nil {
				release()
				return nil, err
			}
		}
		current, err := fs.namespace.Get(entry.File.h.inode)
		if err != nil {
			release()
			return nil, err
		}
		if entry.Window {
			if current.Size != entry.Size {
				release()
				return nil, errors.New("external file version conflict")
			}
			var existing chunk.Ref
			if entry.Index < len(current.Chunks) {
				existing = current.Chunks[entry.Index]
			}
			if existing != entry.Previous {
				release()
				return nil, errors.New("external file version conflict")
			}
		} else {
			if !sameExternalVersionImageMode(current, entry.Version, entry.snapshotVersion, entry.snapshot, entry.logical) {
				release()
				return nil, errors.New("external file version conflict")
			}
			if entry.Size < current.Size {
				release()
				return nil, errors.New("external write cannot truncate")
			}
		}
		if entry.Admit != nil && !implementsCommitAdmission(fs.namespace.Store().Engine) {
			release()
			return nil, errors.New("metadata engine cannot enforce external ownership admission")
		}
		if err := fs.quota.Set(entry.File.h.inode, entry.Size); err != nil {
			release()
			return nil, err
		}
		quotaTouched = true
	}
	preparer, err := fs.namespace.BeginPreparedModification(ctx)
	if err != nil {
		release()
		return nil, err
	}
	return &PreparedExternalCommitBatch{fs: fs, entries: entries, preparer: preparer}, nil
}

// Len reports the number of mappings in the batch.
func (p *PreparedExternalCommitBatch) Len() int {
	if p == nil {
		return 0
	}
	return len(p.entries)
}

// Payload returns the prepared native namespace command after BindWindows.
func (p *PreparedExternalCommitBatch) Payload() []byte {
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

// BindWindows captures all K prospective inode images inside one ordered range.
// refs is in caller input order; internal file-gate and command order is stable
// inode order. The one native namespace command binds exactSequence.
func (p *PreparedExternalCommitBatch) BindWindows(ctx context.Context, refs []chunk.Ref, exactSequence uint64) (err error) {
	if p == nil {
		return meta.ErrPreparedModificationConsumed
	}
	p.mu.Lock()
	if p.done || p.plan != nil {
		p.mu.Unlock()
		return meta.ErrPreparedModificationConsumed
	}
	p.mu.Unlock()
	if len(refs) != len(p.entries) {
		return syscall.EINVAL
	}
	if ctx == nil {
		ctx = context.Background()
	}
	byInput := make([]chunk.Ref, len(refs))
	copy(byInput, refs)
	succeeded := false
	defer func() {
		if !succeeded {
			p.abortPrepared()
		}
	}()
	items := make([]meta.ModificationBatchItem, len(p.entries))
	cs := int64(p.fs.ChunkSize())
	for index, entry := range p.entries {
		reference := byInput[entry.order]
		if reference.RawSize != min(cs, entry.Size-int64(entry.Index)*cs) ||
			reference.Codec == chunk.StagedCodec || chunk.ValidateHash(reference.Hash) != nil ||
			reference.RawSize < 1 || reference.RawSize > cs {
			return errors.New("invalid external reference")
		}
		if _, err := chunk.LeafRefs(reference); err != nil {
			return err
		}
		item := entry.ExternalDirectBatchItem
		items[index] = meta.ModificationBatchItem{
			Inode: item.File.h.inode,
			Admit: item.Admit,
			Change: func(e *meta.Entry) error {
				if !entry.Expires.IsZero() && !time.Now().Before(entry.Expires) {
					return syscall.ESTALE
				}
				var current chunk.Ref
				if entry.Index < len(e.Chunks) {
					current = e.Chunks[entry.Index]
				}
				if entry.Window {
					if e.Size != entry.Size || current != entry.Previous {
						return errors.New("external file version conflict")
					}
				} else {
					if !sameExternalVersionImageMode(*e, entry.Version, entry.snapshotVersion, entry.snapshot, entry.logical) {
						return errors.New("external file version conflict")
					}
					if entry.Size < e.Size {
						return errors.New("external write cannot truncate")
					}
				}
				count := int((entry.Size + cs - 1) / cs)
				if count > len(e.Chunks) {
					e.Chunks = append(e.Chunks, make([]chunk.Ref, count-len(e.Chunks))...)
				}
				e.Chunks[entry.Index] = reference
				e.Size = entry.Size
				e.ModTime = time.Now().UTC()
				e.ChangeTime = e.ModTime
				return nil
			},
		}
	}
	plan, err := p.preparer.PrepareBatch(ctx, items)
	if err != nil {
		return err
	}
	if err := plan.Bind(exactSequence); err != nil {
		plan.Abort()
		return err
	}
	p.mu.Lock()
	p.plan = plan
	p.mu.Unlock()
	succeeded = true
	return nil
}

// Publish installs all K mappings, invalidates stale local metadata images and
// performs one metadata Sync covering the complete batch. The durable range has
// already applied each native command. A panic after that point enters the
// namespace recovery barrier but never leaves a file or mutation gate held.
func (p *PreparedExternalCommitBatch) Publish(ctx context.Context, exactSequence uint64) error {
	return p.publish(ctx, exactSequence, nil)
}

// PublishCommitted is the exact-range form of Publish. proof may authorize
// skipping only the duplicate post-publication metadata Sync after this batch's
// native namespace command has already applied and synced in the ordered range.
// A missing, foreign, stale or revoked proof retains the original full path.
// The caller retains ownership of proof and must revoke it at the operation
// boundary; this method consumes it at most once.
func (p *PreparedExternalCommitBatch) PublishCommitted(ctx context.Context, exactSequence uint64, proof meta.PostCommitRangeProof) error {
	return p.publish(ctx, exactSequence, proof)
}

func (p *PreparedExternalCommitBatch) publish(ctx context.Context, exactSequence uint64, proof meta.PostCommitRangeProof) (err error) {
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
	defer p.releaseGates()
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
	for index := range p.entries {
		entry := &p.entries[index]
		if p.fs.staging != nil {
			state := p.fs.stagedFile(entry.File.h.inode)
			state.mu.Lock()
			state.loaded = false
			state.mu.Unlock()
		}
		entry.File.h.mu.Lock()
		entry.File.h.entryLoaded = false
		entry.File.h.mu.Unlock()
		entry.File.h.markDirty()
	}
	generations := make([]uint64, len(p.entries))
	for index := range p.entries {
		generations[index] = p.entries[index].File.h.dirtyGeneration.Load()
	}
	if err := p.confirmOrSyncMetadata(ctx, proof, exactSequence); err != nil {
		return err
	}
	for index := range p.entries {
		p.entries[index].File.h.markDurableAt(generations[index], true)
	}
	return nil
}

// confirmOrSyncMetadata uses at most one exact range proof. It never treats a
// stale proof as success and never retries through a weaker path after a
// proof-confirmation error.
func (p *PreparedExternalCommitBatch) confirmOrSyncMetadata(ctx context.Context, proof meta.PostCommitRangeProof, exactSequence uint64) error {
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

// Abort releases every file gate, quota adjustment and the namespace mutation
// reservation. It is idempotent.
func (p *PreparedExternalCommitBatch) Abort() {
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
	} else {
		p.preparer.Abort()
	}
	p.releaseGates()
	p.fs.reconcileQuota()
}

func (p *PreparedExternalCommitBatch) abortPrepared() {
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return
	}
	p.done = true
	p.mu.Unlock()
	p.preparer.Abort()
	p.releaseGates()
	p.fs.reconcileQuota()
}

func (p *PreparedExternalCommitBatch) releaseGates() {
	for index := len(p.entries) - 1; index >= 0; index-- {
		p.entries[index].File.h.opMu.Unlock()
		p.entries[index].File.mu.Unlock()
	}
}
