package core

import (
	"context"
	"math"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// AttrUpdate changes only the fields whose pointers are non-nil.
type AttrUpdate struct {
	Size    *int64
	Mode    *uint32
	UID     *uint32
	GID     *uint32
	ModTime *time.Time
}

// Open creates a handle for an existing regular-file inode.
func (f *FileSystem) Open(inode uint64) (*Handle, error) {
	entry, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return nil, err
	}
	if err := regularFileError(entry.Kind); err != nil {
		return nil, err
	}
	return &Handle{fs: f, inode: inode, name: entry.Name}, nil
}

func (f *FileSystem) HasWriteback() bool { return f.staging != nil }

// Attr includes mutable raw writes that have not yet reached metadata.
func (f *FileSystem) Attr(inode uint64) (meta.Entry, error) {
	entry, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return meta.Entry{}, err
	}
	if f.staging != nil && entry.Kind == meta.KindFile {
		// Reads must not create mutable state for every inode visited. Writers
		// publish their state before modifying it; the retained pointer remains
		// valid if an unlink removes it from the map after unlock.
		f.stagedMu.Lock()
		state := f.stagedFiles[inode]
		f.stagedMu.Unlock()
		if state != nil {
			state.mu.Lock()
			if state.loaded {
				entry.Size, entry.ModTime = state.size, state.modTime
			}
			state.mu.Unlock()
		}
	}
	return entry, nil
}

func applyAttr(entry *meta.Entry, update AttrUpdate) {
	if update.Mode != nil {
		entry.Mode = *update.Mode & 0o7777
	}
	if update.UID != nil {
		entry.UID = *update.UID
	}
	if update.GID != nil {
		entry.GID = *update.GID
	}
	if update.ModTime != nil {
		entry.ModTime = *update.ModTime
	}
}

// SetAttr preserves pending writes and retires truncated raw references through
// the same durable metadata path used by regular writes.
func (f *FileSystem) SetAttr(ctx context.Context, inode uint64, update AttrUpdate) (meta.Entry, error) {
	if f.history != nil {
		var entry meta.Entry
		err := f.mutateHistory(ctx, inode, "setattr", func() error { var err error; entry, err = f.setAttr(ctx, inode, update); return err })
		return entry, err
	}
	return f.setAttr(ctx, inode, update)
}

func (f *FileSystem) setAttr(ctx context.Context, inode uint64, update AttrUpdate) (meta.Entry, error) {
	if err := ctx.Err(); err != nil {
		return meta.Entry{}, err
	}
	attr, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return meta.Entry{}, err
	}
	if attr.Kind != meta.KindFile {
		if update.Size != nil {
			return meta.Entry{}, regularFileError(attr.Kind)
		}
		// Special inodes have no stream or raw writeback state. Attribute-only
		// changes stay in metadata even when the volume has a staging cache.
		return f.namespace.Modify(ctx, inode, func(entry *meta.Entry) error {
			applyAttr(entry, update)
			return nil
		})
	}
	if update.Size != nil && (*update.Size < 0 || *update.Size > math.MaxInt64-int64(f.splitter.Size)) {
		return meta.Entry{}, syscall.EFBIG
	}
	if f.staging != nil {
		state := f.stagedFile(inode)
		state.mu.Lock()
		entry, jobs, err := f.setAttrStagedLocked(ctx, state, inode, update)
		state.mu.Unlock()
		submitErr := f.submitRawStaged(ctx, state, inode, jobs)
		if err != nil {
			return meta.Entry{}, err
		}
		return entry, submitErr
	}
	entry, err := f.namespace.Get(inode)
	if err != nil {
		return meta.Entry{}, err
	}
	if update.Size != nil {
		if entry.Kind != meta.KindFile {
			return meta.Entry{}, syscall.EISDIR
		}
		if err := f.resize(ctx, &entry, *update.Size); err != nil {
			return meta.Entry{}, err
		}
	}
	applyAttr(&entry, update)
	if err := f.namespace.Update(ctx, entry); err != nil {
		f.quota.Reconcile(f.namespace.Snapshot())
		return meta.Entry{}, err
	}
	return entry, nil
}

func (f *FileSystem) setAttrStagedLocked(ctx context.Context, state *stagedFile, inode uint64, update AttrUpdate) (meta.Entry, []*pendingChunk, error) {
	var jobs []*pendingChunk
	entry, err := f.stagedEntry(state, inode)
	if err != nil {
		return meta.Entry{}, nil, err
	}
	if update.Size != nil {
		if entry.Kind != meta.KindFile {
			return meta.Entry{}, nil, syscall.EISDIR
		}
		size := *update.Size
		if err := f.quota.Set(inode, size); err != nil {
			return meta.Entry{}, nil, err
		}
		if size < state.size {
			count := int((size + int64(f.splitter.Size) - 1) / int64(f.splitter.Size))
			if count > 0 && size%int64(f.splitter.Size) != 0 {
				index := count - 1
				pending := state.pending[index]
				if pending == nil {
					pending, err = f.rawForStagedWrite(ctx, state, inode, index)
					if err != nil {
						return meta.Entry{}, nil, err
					}
					state.pending[index] = pending
					f.stagedBuffers.Add(1)
					f.stagedMutable.Add(1)
				}
				tail := int(size % int64(f.splitter.Size))
				clear(pending.raw[tail:])
				markStagedWritten(pending, tail, len(pending.raw))
			}
			for index, pending := range state.pending {
				if index >= count {
					f.rawBuffers.put(pending.raw, pending.mapped)
					delete(state.pending, index)
					f.stagedBuffers.Add(-1)
					f.stagedMutable.Add(-1)
				}
			}
			for index := range state.active {
				if index >= count {
					delete(state.active, index)
				}
			}
		}
		state.size, state.modTime = size, time.Now().UTC()
		jobs, err = f.flushStagedLocked(ctx, state, inode)
		if err != nil {
			return meta.Entry{}, jobs, err
		}
	}
	updated, err := f.namespace.Modify(ctx, inode, func(current *meta.Entry) error {
		applyAttr(current, update)
		if update.ModTime != nil {
			state.modTime = *update.ModTime
		}
		return nil
	})
	if err != nil {
		return meta.Entry{}, jobs, err
	}
	updated.Size, updated.ModTime = state.size, state.modTime
	return updated, jobs, nil
}

// Remove retires raw data only after the namespace deletion is durable. Files
// without chunk references do not pin cache data, so their namespace update can
// stay in the normal asynchronous metadata commit path without a per-unlink
// fsync barrier.
func (f *FileSystem) Remove(ctx context.Context, inode uint64) error {
	if f.history != nil {
		return f.mutateHistory(ctx, inode, "unlink", func() error { return f.remove(ctx, inode) })
	}
	return f.remove(ctx, inode)
}

func (f *FileSystem) remove(ctx context.Context, inode uint64) error {
	entry, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return err
	}
	if f.staging != nil && entry.Kind == meta.KindFile {
		state := f.stagedFile(inode)
		state.mu.Lock()
		latest, err := f.namespace.Get(inode)
		if err != nil {
			state.mu.Unlock()
			return err
		}
		if err := f.namespace.Remove(ctx, inode); err != nil {
			state.mu.Unlock()
			return err
		}
		// The namespace no longer owns this logical size. Retiring raw refs
		// may return early or fail its durability barrier after deletion.
		f.quota.Remove(inode)
		refs := append([]chunk.Ref(nil), latest.Chunks...)
		for index, pending := range state.pending {
			f.rawBuffers.put(pending.raw, pending.mapped)
			delete(state.pending, index)
			f.stagedBuffers.Add(-1)
			f.stagedMutable.Add(-1)
		}
		state.active = make(map[int]*pendingChunk)
		state.loaded = false
		state.removed = true
		idle := len(state.jobs) == 0
		state.mu.Unlock()
		if idle {
			f.forgetStagedFile(inode, state)
		}
		if len(refs) == 0 {
			return nil
		}
		for _, ref := range refs {
			f.retireStaged(ref)
		}
		if f.staging.UnderPressure() {
			return f.syncStagedMetadata(ctx)
		}
	} else {
		if err := f.namespace.Remove(ctx, inode); err != nil {
			return err
		}
		f.quota.Remove(inode)
	}
	return nil
}
