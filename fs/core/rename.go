package core

import (
	"context"

	"github.com/lfhy/compactfs/fs/meta"
)

// Rename atomically replaces a compatible destination and retires its quota
// and raw-cache references after its last open owner releases. Open destination
// files and explicitly retained metadata remain usable without a name.
func (f *FileSystem) Rename(ctx context.Context, inode, newParent uint64, newName string) error {
	if f.history != nil {
		return f.renameHistory(ctx, inode, newParent, newName)
	}
	return f.rename(ctx, inode, newParent, newName)
}

func (f *FileSystem) rename(ctx context.Context, inode, newParent uint64, newName string) error {
	if removed, fast, err := f.tryClosedDentry(ctx, func(_ bool) (meta.Entry, error) {
		return f.namespace.RenameReplaceWithPlan(ctx, inode, newParent, newName, meta.MutationPlan{})
	}); fast {
		if err != nil {
			return err
		}
		f.markHandleDirty(inode)
		f.markHandleDirty(removed.Inode)
		if removed.Inode == 0 {
			return nil
		}
		f.retireReplaced(removed)
		if f.staging != nil && f.staging.UnderPressure() {
			return f.syncStagedMetadata(ctx)
		}
		return nil
	}
	removed, err := f.mutateDentry(ctx, func() (meta.Entry, error) {
		return f.renameTarget(inode, newParent, newName)
	}, func(retain bool) (meta.Entry, error) {
		if retain {
			return f.namespace.RenameReplaceRetained(ctx, inode, newParent, newName)
		}
		return f.namespace.RenameReplace(ctx, inode, newParent, newName)
	})
	if err != nil {
		return err
	}
	f.markHandleDirty(inode)
	f.markHandleDirty(removed.Inode)
	if removed.Inode == 0 {
		return nil
	}
	f.retireReplaced(removed)
	if f.staging != nil && f.staging.UnderPressure() {
		return f.syncStagedMetadata(ctx)
	}
	return nil
}

func (f *FileSystem) retireReplaced(removed meta.Entry) {
	if removed.Inode == 0 {
		return
	}
	f.quota.Remove(removed.Inode)
	// 只在最后一个名称和打开者均释放后，才会有实际退休的 inode。
	f.reclaim.retire(removed.Chunks)
	if f.staging == nil || removed.Kind != meta.KindFile {
		return
	}
	state := f.stagedFile(removed.Inode)
	state.mu.Lock()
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
		f.forgetStagedFile(removed.Inode, state)
	}
	if len(removed.Chunks) == 0 {
		return
	}
	for _, ref := range removed.Chunks {
		f.retireStaged(ref)
	}
}
