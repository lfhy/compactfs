package core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

var ErrHistoryDisabled = errors.New("file history is disabled")

type historyState struct {
	retention meta.HistoryRetention
	// A rename/restore excludes all file mutations so paths and both sides of
	// a replacement are captured together. Unrelated writes use striped locks.
	topology sync.RWMutex
	files    [64]sync.Mutex
	journal  *historyJournal
}

func (f *FileSystem) HistoryEnabled() bool { return f.history != nil }

func (f *FileSystem) lockHistory(inode uint64) func() {
	f.history.topology.RLock()
	mu := &f.history.files[inode%uint64(len(f.history.files))]
	mu.Lock()
	return func() { mu.Unlock(); f.history.topology.RUnlock() }
}

func (f *FileSystem) syncHistoryMetadata(ctx context.Context) error {
	if s, ok := f.namespace.Store().Engine.(meta.Syncer); ok {
		return s.Sync(ctx)
	}
	return nil
}

func (f *FileSystem) flushHistoryInode(ctx context.Context, inode uint64) error {
	e, err := f.namespace.Get(inode)
	if err != nil {
		return err
	}
	if e.Kind == meta.KindFile && f.staging != nil {
		// Completed history writes already own immutable backend refs. Do not
		// submit three additional fsyncs for a clean preimage/checkpoint.
		f.stagedMu.Lock()
		state := f.stagedFiles[inode]
		f.stagedMu.Unlock()
		dirty := false
		if state != nil {
			state.mu.Lock()
			dirty = len(state.pending) > 0 || len(state.jobs) > 0 || len(state.active) > 0
			err = state.firstErr
			state.mu.Unlock()
			if err != nil {
				return err
			}
		}
		for _, ref := range e.Chunks {
			if ref.Codec == chunk.StagedCodec {
				dirty = true
				break
			}
		}
		if dirty {
			return (&Handle{fs: f, inode: inode}).flush(ctx)
		}
	} else if e.Kind == meta.KindFile {
		if h := f.sharedHandle(inode); h != nil {
			return h.flush(ctx)
		}
	}
	return nil
}

func (f *FileSystem) historyImage(ctx context.Context, inode uint64, operation, label string, off, length int64) (meta.HistoryVersion, error) {
	if err := f.flushHistoryInode(ctx, inode); err != nil {
		return meta.HistoryVersion{}, err
	}
	e, err := f.namespace.Get(inode)
	if err != nil {
		return meta.HistoryVersion{}, err
	}
	p, err := f.namespace.Path(inode)
	if err != nil {
		return meta.HistoryVersion{}, err
	}
	return meta.HistoryVersion{Operation: operation, Label: label, Path: p, Offset: off, Length: length, Entry: e}, nil
}

func (f *FileSystem) recordHistory(ctx context.Context, inode uint64, operation, label string, off, length int64) (meta.HistoryVersion, error) {
	v, err := f.historyImage(ctx, inode, operation, label, off, length)
	if err != nil {
		return v, err
	}
	result, err := f.namespace.Store().RecordHistory(ctx, []meta.HistoryVersion{v}, f.history.retention)
	if err != nil {
		return meta.HistoryVersion{}, err
	}
	return result[0], nil
}

func (h *Handle) writeHistory(ctx context.Context, data []byte, off int64) error {
	if h.fs.history.journal != nil {
		if len(data) != 0 {
			// Journal writes do not enter writeBuffered; mark before appending so
			// a full journal or cancelled append cannot make Close skip retry.
			h.markDirty()
		}
		return h.writeJournalHistory(ctx, data, off)
	}
	return h.writeBackendHistory(ctx, data, off)
}

func (h *Handle) writeBackendHistory(ctx context.Context, data []byte, off int64) error {
	if err := h.fs.checkWriteRange(off, len(data)); err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	f := h.fs
	unlock := f.lockHistory(h.inode)
	defer unlock()
	return h.writeBackendHistoryLocked(ctx, data, off)
}

// The caller holds the inode stripe or the exclusive topology gate.
func (h *Handle) writeBackendHistoryLocked(ctx context.Context, data []byte, off int64) error {
	f := h.fs
	if f.staging == nil {
		if err := h.flush(ctx); err != nil {
			return err
		}
	}
	if _, err := f.recordHistory(ctx, h.inode, "write", "", off, int64(len(data))); err != nil {
		return err
	}
	// Another handle may have replaced this manifest since our last operation.
	// Successful history writes leave no private mutable tail behind.
	h.mu.Lock()
	h.entryLoaded = false
	h.mu.Unlock()
	if err := h.writeBuffered(ctx, data, off); err != nil {
		return err
	}
	if err := h.flush(ctx); err != nil {
		return err
	}
	if f.staging != nil {
		return nil
	} // flush already synchronized backend refs
	return f.syncHistoryMetadata(ctx)
}

func (f *FileSystem) mutateHistory(ctx context.Context, inode uint64, operation string, mutate func() error) error {
	f.history.topology.Lock()
	defer f.history.topology.Unlock()
	if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
		return err
	}
	// The root cannot be deleted/restored; root attribute changes have no
	// file history. Regular directories retain their own attributes only.
	if inode != 1 {
		if _, err := f.recordHistory(ctx, inode, operation, "", 0, 0); err != nil {
			return err
		}
	}
	if err := mutate(); err != nil {
		return err
	}
	f.markHandleDirty(inode)
	if operation != "unlink" {
		if err := f.flushHistoryInode(ctx, inode); err != nil {
			return err
		}
	}
	return f.syncHistoryMetadata(ctx)
}

func (f *FileSystem) renameHistory(ctx context.Context, inode, parent uint64, name string) error {
	f.history.topology.Lock()
	defer f.history.topology.Unlock()
	if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
		return err
	}
	source, err := f.historyImage(ctx, inode, "rename", "", 0, 0)
	if err != nil {
		return err
	}
	if source.Entry.Parent == parent && source.Entry.Name == name {
		return nil
	}
	versions := []meta.HistoryVersion{source}
	target, err := f.namespace.Lookup(parent, name)
	if err == nil {
		if target.Inode == inode {
			return nil
		}
		v, e := f.historyImage(ctx, target.Inode, "replace", "", 0, 0)
		if e != nil {
			return e
		}
		versions = append(versions, v)
	} else if !errors.Is(err, meta.ErrNotFound) {
		return err
	}
	if _, err := f.namespace.Store().RecordHistory(ctx, versions, f.history.retention); err != nil {
		return err
	}
	if err := f.rename(ctx, inode, parent, name); err != nil {
		return err
	}
	f.markHandleDirty(inode)
	return f.syncHistoryMetadata(ctx)
}

// HistoryVersions can read retained records even when automatic recording is off.
func (f *FileSystem) HistoryVersions(ctx context.Context, q meta.HistoryQuery) ([]meta.HistoryVersion, error) {
	if err := f.syncHistoryJournal(ctx, true); err != nil {
		return nil, err
	}
	return f.namespace.Store().ListHistory(ctx, q)
}

// CheckpointFile saves the current complete file/directory image. Ordinary
// successful history writes have already drained every handle to backend.
func (f *FileSystem) CheckpointFile(ctx context.Context, inode uint64, label string) (meta.HistoryVersion, error) {
	if f.history == nil {
		return meta.HistoryVersion{}, ErrHistoryDisabled
	}
	f.history.topology.Lock()
	defer f.history.topology.Unlock()
	if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
		return meta.HistoryVersion{}, err
	}
	return f.recordHistory(ctx, inode, "checkpoint", label, 0, 0)
}

func (f *FileSystem) validateHistoryGeometry(entry meta.Entry) error {
	if entry.Size < 0 {
		return errors.New("negative history size")
	}
	count := entry.Size / int64(f.splitter.Size)
	if entry.Size%int64(f.splitter.Size) != 0 {
		count++
	}
	if int64(len(entry.Chunks)) > count {
		return errors.New("history manifest exceeds file size")
	}
	for _, ref := range entry.Chunks {
		if ref.Hash == "" {
			continue
		}
		if ref.RawSize <= 0 || ref.RawSize > int64(f.splitter.Size) {
			return errors.New("invalid history chunk size")
		}
		if err := f.chunks.CheckCodec(ref.Codec); err != nil {
			return err
		}
	}
	return nil
}

func (f *FileSystem) validateHistoryVersion(v meta.HistoryVersion) error {
	if err := f.validateHistoryGeometry(v.Entry); err != nil {
		return err
	}
	for _, patch := range v.Patches {
		if patch.Ref.RawSize <= 0 || patch.Ref.RawSize > int64(f.splitter.Size) {
			return errors.New("invalid history delta object size")
		}
		if err := f.chunks.CheckCodec(patch.Ref.Codec); err != nil {
			return err
		}
	}
	return nil
}

// RestoreVersion publishes a saved file image with a NEW inode. Stop/detach FUSE,
// Afero and NBD exports and their handles before using this maintenance API;
// it does not invalidate kernel pages or frontend handle caches. The CLI holds
// the offline storage lock. A replace captures the displaced target first.
// A saved directory restores that directory only, not a recursive tree. An
// existing compatible directory keeps its inode and children while attributes
// are restored, with a protected preimage just like a replaced file.
func (f *FileSystem) RestoreVersion(ctx context.Context, id, parent uint64, name string, replace bool) (meta.Entry, error) {
	if f.history == nil {
		return meta.Entry{}, ErrHistoryDisabled
	}
	f.history.topology.Lock()
	defer f.history.topology.Unlock()
	if err := f.checkpointHistoryJournalLocked(ctx); err != nil {
		return meta.Entry{}, err
	}
	v, err := f.namespace.Store().HistoryVersion(ctx, id)
	if err != nil {
		return meta.Entry{}, err
	}
	return f.restoreHistoryImageLocked(ctx, v, parent, name, replace)
}

func (f *FileSystem) checkHistoryObjects(ctx context.Context, v meta.HistoryVersion) error {
	if err := f.validateHistoryVersion(v); err != nil {
		return err
	}
	for _, ref := range v.References() {
		if ref.Hash == "" {
			continue
		}
		leaves, err := chunk.LeafRefs(ref)
		if err != nil {
			return err
		}
		for _, leaf := range leaves {
			key, err := chunk.Key(leaf.Hash)
			if err != nil {
				return err
			}
			info, err := f.chunks.Backend.Stat(ctx, key)
			if err != nil {
				return fmt.Errorf("history chunk %s: %w", leaf.Hash, err)
			}
			if info.Size != leaf.StoredSize {
				return fmt.Errorf("history chunk %s size mismatch", leaf.Hash)
			}
		}
	}
	return nil
}

// Caller owns the exclusive history topology gate. A maintenance batch may
// supply a spooled image whose original history ID was pruned by a replacement.
func (f *FileSystem) restoreHistoryImageLocked(ctx context.Context, v meta.HistoryVersion, parent uint64, name string, replace bool) (meta.Entry, error) {
	if err := f.checkHistoryObjects(ctx, v); err != nil {
		return meta.Entry{}, err
	}
	var err error
	if len(v.Patches) != 0 {
		v.Entry, err = f.materializeHistory(ctx, v)
		if err != nil {
			return meta.Entry{}, err
		}
	}
	var displaced meta.Entry
	target, err := f.namespace.Lookup(parent, name)
	if err == nil {
		if !replace {
			return meta.Entry{}, meta.ErrExists
		}
		operation := "restore-replace"
		directory := target.Kind == meta.KindDirectory && v.Entry.Kind == meta.KindDirectory
		if directory {
			operation = "restore-directory"
		}
		image, err := f.historyImageAt(ctx, parent, name, operation)
		if err != nil {
			return meta.Entry{}, err
		}
		if _, err := f.namespace.Store().RecordHistory(ctx, []meta.HistoryVersion{image}, f.history.retention); err != nil {
			return meta.Entry{}, err
		}
		if directory {
			restored, err := f.namespace.RestoreAttributes(ctx, target.Inode, v.Entry)
			if err != nil {
				return meta.Entry{}, err
			}
			return restored, f.syncHistoryMetadata(ctx)
		}
		displaced = target
	} else if !errors.Is(err, meta.ErrNotFound) {
		return meta.Entry{}, err
	}
	used := f.quota.UsageBytes()
	if displaced.Kind == meta.KindFile && displaced.Nlink <= 1 {
		used -= displaced.Size
	}
	if v.Entry.Kind == meta.KindFile {
		if v.Entry.Size > math.MaxInt64-used {
			return meta.Entry{}, quota.ErrExceeded
		}
		if limit := f.quota.LimitBytes(); limit > 0 && used+v.Entry.Size > limit {
			return meta.Entry{}, quota.ErrExceeded
		}
	}
	restored, removed, err := f.namespace.RestoreEntry(ctx, v.Entry, parent, name, replace)
	if err != nil {
		return meta.Entry{}, err
	}
	f.retireReplaced(removed)
	f.quota.Remove(removed.Inode)
	if restored.Kind == meta.KindFile {
		if err := f.quota.Set(restored.Inode, restored.Size); err != nil {
			// Only an out-of-contract concurrent mutation can invalidate the
			// quota check above. Keep accounting accurate on that error path.
			f.reconcileQuota()
			return restored, err
		}
	}
	if err := f.syncHistoryMetadata(ctx); err != nil {
		return restored, err
	}
	return restored, nil
}
