package core

import (
	"context"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// AttrUpdate changes only the fields whose pointers are non-nil.
type AttrUpdate struct {
	Size       *int64
	Mode       *uint32
	UID        *uint32
	GID        *uint32
	ModTime    *time.Time
	AccessTime *time.Time
}

// Open creates a handle for an existing regular-file inode.
func (f *FileSystem) Open(inode uint64) (*Handle, error) {
	gate := &f.openGates[inode%uint64(len(f.openGates))]
	gate.Lock()
	defer gate.Unlock()
	f.topologyMu.RLock()
	defer f.topologyMu.RUnlock()
	entry, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return nil, err
	}
	if err := regularFileError(entry.Kind); err != nil {
		return nil, err
	}
	file, _ := f.registerOpenLocked(inode, entry.Name)
	return file.h, nil
}

func (f *FileSystem) HasWriteback() bool { return f.staging != nil }

// Attr includes mutable raw writes that have not yet reached metadata.
func (f *FileSystem) Attr(inode uint64) (meta.Entry, error) {
	entry, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return meta.Entry{}, err
	}
	return f.currentAttr(entry)
}

// currentAttr combines a bounded namespace attribute snapshot with existing
// mutable state. With no loaded state, the supplied snapshot is already the
// complete result. A loaded writer must re-read namespace attributes together
// with its timestamp ordering so later metadata changes are not overwritten.
func (f *FileSystem) currentAttr(entry meta.Entry) (meta.Entry, error) {
	var err error
	inode := entry.Inode
	if f.staging != nil && entry.Kind == meta.KindFile {
		// Reads must not create mutable state for every inode visited. Writers
		// publish their state before modifying it; the retained pointer remains
		// valid if an unlink removes it from the map after unlock.
		f.stagedMu.RLock()
		state := f.stagedFiles[inode]
		f.stagedMu.RUnlock()
		if state != nil {
			state.mu.Lock()
			if state.loaded {
				entry, err = f.namespace.AttrWithWrite(inode, state.size, state.writeStamp)
			}
			state.mu.Unlock()
		}
	} else if entry.Kind == meta.KindFile {
		// Opening a file only registers a shared handle; mutable attributes are
		// loaded later by the first write. Avoid the global map lock for the
		// closed-file case. The count is sampled after the namespace snapshot,
		// so a later Open is concurrent with this lookup rather than hidden by it.
		if f.openHandleCount.Load() == 0 {
			return entry, nil
		}
		if h := f.sharedHandle(inode); h != nil {
			h.mu.Lock()
			if h.entryLoaded {
				entry, err = f.namespace.AttrWithWrite(inode, h.entry.Size, h.writeStamp)
			}
			h.mu.Unlock()
		}
	}
	return entry, err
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
	if update.AccessTime != nil {
		entry.AccessTime = *update.AccessTime
	}
}

func metadataAttributes(update AttrUpdate) meta.AttributeUpdate {
	attrs := meta.AttributeUpdate{Mode: update.Mode, UID: update.UID, GID: update.GID, ModTime: update.ModTime, AccessTime: update.AccessTime}
	if update.Mode != nil {
		mode := *update.Mode & 0o7777
		attrs.Mode = &mode
	}
	return attrs
}

// SetAttr preserves pending writes and retires truncated raw references through
// the same durable metadata path used by regular writes.
func (f *FileSystem) SetAttr(ctx context.Context, inode uint64, update AttrUpdate) (meta.Entry, error) {
	attr, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return meta.Entry{}, err
	}
	if attr.Kind == meta.KindFile {
		if update.Size == nil && f.staging == nil && f.history == nil {
			gate := &f.openGates[inode%uint64(len(f.openGates))]
			gate.Lock()
			f.openMu.Lock()
			closed := f.openHandles[inode] == nil
			f.openMu.Unlock()
			if closed {
				defer gate.Unlock()
				if err := ctx.Err(); err != nil {
					return meta.Entry{}, err
				}
				// No mutable state exists, and Open cannot register any until
				// this reply is selected. Existing handles, even with zero
				// references, must use the flush/error path below.
				return f.namespace.UpdateAttributes(ctx, inode, metadataAttributes(update))
			}
			gate.Unlock()
		}
		if update.Size != nil {
			if err := f.checkFileSize(*update.Size); err != nil {
				return meta.Entry{}, err
			}
		}
		h, err := f.Open(inode)
		if err != nil {
			return meta.Entry{}, err
		}
		defer h.releaseReference()
		h.opMu.Lock()
		defer h.opMu.Unlock()
		if f.staging == nil {
			if err := h.flush(ctx); err != nil {
				return meta.Entry{}, err
			}
		}
		entry, err := f.setAttrWithHistory(ctx, inode, update)
		if err == nil {
			h.markDirty()
			h.mu.Lock()
			h.entryLoaded = false
			h.mu.Unlock()
		}
		return entry, err
	}
	return f.setAttrWithHistory(ctx, inode, update)
}

func (f *FileSystem) setAttrWithHistory(ctx context.Context, inode uint64, update AttrUpdate) (meta.Entry, error) {
	if f.history != nil {
		var entry meta.Entry
		err := f.mutateHistory(ctx, inode, "setattr", func() error { var err error; entry, err = f.setAttr(ctx, inode, update); return err })
		return entry, err
	}
	return f.setAttr(ctx, inode, update)
}

func (f *FileSystem) setAttr(ctx context.Context, inode uint64, update AttrUpdate) (meta.Entry, error) {
	// 从截断读取旧块直到替换整个条目，必须使用同一个回收代次。
	if g := f.reclaim; g != nil {
		defer g.leave(g.enter())
	}
	if err := ctx.Err(); err != nil {
		return meta.Entry{}, err
	}
	attr, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return meta.Entry{}, err
	}
	if update.Size == nil && (attr.Kind != meta.KindFile || f.staging == nil) {
		return f.namespace.UpdateAttributes(ctx, inode, metadataAttributes(update))
	}
	if attr.Kind != meta.KindFile {
		return meta.Entry{}, regularFileError(attr.Kind)
	}
	if update.Size != nil {
		if err := f.checkFileSize(*update.Size); err != nil {
			return meta.Entry{}, err
		}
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
	var retired []chunk.Ref
	if update.Size != nil {
		if entry.Kind != meta.KindFile {
			return meta.Entry{}, syscall.EISDIR
		}
		// 缩短时尾块也可能被重写。仅在命名空间成功更新后提交这段旧引用。
		if f.reclaim != nil && *update.Size >= 0 && *update.Size < entry.Size {
			at := int(*update.Size / int64(f.splitter.Size))
			if at < len(entry.Chunks) {
				// resize 会构造新的切片。这里只借用原条目的尾部，不额外复制长文件。
				retired = entry.Chunks[at:]
			}
		}
		if err := f.resize(ctx, &entry, *update.Size); err != nil {
			return meta.Entry{}, err
		}
	}
	applyAttr(&entry, update)
	entry.ChangeTime = time.Now().UTC()
	if err := f.namespace.Update(ctx, entry); err != nil {
		f.reconcileQuota()
		return meta.Entry{}, err
	}
	f.reclaim.retire(retired)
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
		state.writeStamp = f.namespace.NewWriteStamp()
		state.size, state.modTime = size, state.writeStamp.ModTime
		jobs, err = f.flushStagedLocked(ctx, state, inode)
		if err != nil {
			return meta.Entry{}, jobs, err
		}
	}
	updated, err := f.namespace.UpdateAttributes(ctx, inode, metadataAttributes(update))
	if err != nil {
		return meta.Entry{}, jobs, err
	}
	if update.ModTime != nil {
		state.modTime = *update.ModTime
	}
	updated, err = f.namespace.AttrWithWrite(inode, state.size, state.writeStamp)
	return updated, jobs, err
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
	if removed, fast, err := f.tryClosedDentry(ctx, func(_ bool) (meta.Entry, error) {
		return f.namespace.UnlinkInodeWithPlan(ctx, inode, meta.MutationPlan{})
	}); fast {
		if err != nil {
			return err
		}
		f.markHandleDirty(inode)
		if removed.Inode == 0 {
			return nil
		}
		f.retireReplaced(removed)
		if len(removed.Chunks) != 0 && f.staging != nil && f.staging.UnderPressure() {
			return f.syncStagedMetadata(ctx)
		}
		return nil
	}
	removed, err := f.mutateDentry(ctx, func() (meta.Entry, error) {
		entry, _, err := f.namespace.GetChunk(inode, -1)
		return entry, err
	}, func(retain bool) (meta.Entry, error) {
		if retain {
			return f.namespace.UnlinkInodeRetained(ctx, inode)
		}
		return f.namespace.UnlinkInode(ctx, inode)
	})
	if err != nil {
		return err
	}
	f.markHandleDirty(inode)
	if removed.Inode == 0 {
		return nil
	}
	f.retireReplaced(removed)
	if len(removed.Chunks) != 0 && f.staging != nil && f.staging.UnderPressure() {
		return f.syncStagedMetadata(ctx)
	}
	return nil
}
