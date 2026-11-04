package core

import (
	"context"

	"github.com/lfhy/compactfs/fs/meta"
)

// Rename atomically replaces a compatible destination and retires its quota
// and raw-cache references. Frontends must order this operation against their
// own open handles: flush mutable source manifests and do not replace an open
// destination unless the frontend implements detached-inode lifetime.
func (f *FileSystem) Rename(ctx context.Context, inode, newParent uint64, newName string) error {
	removed, err := f.namespace.RenameReplace(ctx, inode, newParent, newName)
	if err != nil || removed.Inode == 0 {
		return err
	}
	f.quota.Remove(removed.Inode)
	if f.staging == nil || removed.Kind != meta.KindFile {
		return nil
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
		return nil
	}
	for _, ref := range removed.Chunks {
		f.retireStaged(ref)
	}
	if f.staging.UnderPressure() {
		return f.syncStagedMetadata(ctx)
	}
	return nil
}
