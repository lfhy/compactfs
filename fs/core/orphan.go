package core

import (
	"context"
	"errors"
	"sync"
	"time"
)

// InodeReference keeps metadata alive independently of any namespace name.
// Close releases ownership; a failed metadata cleanup remains retryable by Sync.
type InodeReference interface{ Close(context.Context) error }

// InodeRetainer is optional for adapters with directory or metadata-only FDs.
type InodeRetainer interface {
	RetainInode(context.Context, uint64) (InodeReference, error)
}

type inodeReference struct {
	fs     *FileSystem
	inode  uint64
	mu     sync.Mutex
	closed bool
}

func (f *FileSystem) RetainInode(ctx context.Context, inode uint64) (InodeReference, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.topologyMu.Lock()
	defer f.topologyMu.Unlock()
	if _, _, err := f.namespace.GetChunk(inode, -1); err != nil {
		return nil, err
	}
	if f.metadataRefs == nil {
		f.metadataRefs = make(map[uint64]int)
	}
	f.metadataRefs[inode]++
	return &inodeReference{fs: f, inode: inode}, nil
}

func (r *inodeReference) Close(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.fs
	f.topologyMu.Lock()
	defer f.topologyMu.Unlock()
	if !r.closed {
		f.metadataRefs[r.inode]--
		if f.metadataRefs[r.inode] == 0 {
			delete(f.metadataRefs, r.inode)
		}
		r.closed = true
	}
	err := f.reapOrphanLocked(ctx, r.inode)
	if err != nil {
		f.requestOrphanReap()
	}
	return err
}

func (h *Handle) closeReference(ctx context.Context) error {
	f := h.fs
	// File.close has completed its sync and still owns opMu exclusively. A
	// linked inode needs only local reference cleanup; keep topology readers
	// (including unrelated creates) concurrent while excluding unlink/reap.
	// The read lock must cover both the orphan check and handle retirement.
	f.topologyMu.RLock()
	if !f.namespace.IsOrphan(h.inode) {
		defer f.topologyMu.RUnlock()
		f.openMu.Lock()
		defer f.openMu.Unlock()
		if f.openHandles[h.inode] == h && h.refs != 0 {
			h.refs--
			h.forgetIfIdleLocked()
		}
		return nil
	}
	f.topologyMu.RUnlock()
	// Orphan cleanup can mutate metadata. Leave the reference untouched until
	// the original exclusive path rechecks ownership and performs the reap.
	f.topologyMu.Lock()
	defer f.topologyMu.Unlock()
	f.openMu.Lock()
	if f.openHandles[h.inode] != h || h.refs == 0 {
		f.openMu.Unlock()
		return nil
	}
	h.refs--
	f.openMu.Unlock()
	if err := f.reapOrphanLocked(ctx, h.inode); err != nil {
		f.openMu.Lock()
		h.refs++
		f.openMu.Unlock()
		return err
	}
	h.forgetIfIdle()
	return nil
}

// The caller owns topologyMu. In-flight jobs retain the original inode until
// their last publication completes, even after all foreground owners release.
func (f *FileSystem) reapOrphanLocked(ctx context.Context, inode uint64) error {
	if f.metadataRefs[inode] != 0 || !f.namespace.IsOrphan(inode) {
		return nil
	}
	f.openMu.Lock()
	h := f.openHandles[inode]
	busy := false
	if h != nil {
		h.mu.Lock()
		busy = h.refs != 0 || len(h.pending) != 0 || len(h.active) != 0 || len(h.jobs) != 0
		h.mu.Unlock()
	}
	f.openMu.Unlock()
	if !busy && f.staging != nil {
		f.stagedMu.RLock()
		state := f.stagedFiles[inode]
		f.stagedMu.RUnlock()
		if state != nil {
			state.mu.Lock()
			busy = len(state.pending) != 0 || len(state.active) != 0 || len(state.jobs) != 0
			state.mu.Unlock()
		}
	}
	if !busy && f.history != nil && f.history.journal != nil {
		j := f.history.journal
		j.mu.Lock()
		busy = j.files[inode] != nil
		j.mu.Unlock()
	}
	if busy {
		return nil
	}
	removed, err := f.namespace.ReapOrphan(ctx, inode)
	if err != nil {
		return err
	}
	f.retireReplaced(removed)
	return nil
}

func (f *FileSystem) reapOrphans(ctx context.Context) error {
	var result error
	for _, inode := range f.namespace.OrphanInodes() {
		f.topologyMu.Lock()
		err := f.reapOrphanLocked(ctx, inode)
		f.topologyMu.Unlock()
		result = errors.Join(result, err)
	}
	f.topologyMu.Lock()
	f.orphansPending.Store(len(f.namespace.OrphanInodes()) != 0)
	f.topologyMu.Unlock()
	return result
}

func (f *FileSystem) requestOrphanReap() {
	// Ordinary file releases with no detached inode do not start background work.
	if !f.orphansPending.Load() {
		return
	}
	f.orphanMu.Lock()
	defer f.orphanMu.Unlock()
	if f.orphanClosing {
		return
	}
	if f.orphanCancel == nil {
		ctx, cancel := context.WithCancel(context.Background())
		f.orphanCancel = cancel
		f.orphanWake = make(chan struct{}, 1)
		f.orphanDone = make(chan struct{})
		go func() {
			defer close(f.orphanDone)
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-f.orphanWake:
				case <-ticker.C:
				}
				if err := f.reapOrphans(ctx); err != nil && ctx.Err() == nil {
					f.diag.error(LogEntry{Kind: "metadata", Operation: "orphan-reap"}, err)
				}
			}
		}()
	}
	select {
	case f.orphanWake <- struct{}{}:
	default:
	}
}

func (f *FileSystem) stopOrphanReaper() {
	f.orphanMu.Lock()
	f.orphanClosing = true
	cancel, done := f.orphanCancel, f.orphanDone
	f.orphanMu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

var _ InodeRetainer = (*FileSystem)(nil)
