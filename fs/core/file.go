package core

import (
	"context"
	"io"
	"os"
	"sync"
	"syscall"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// File exposes the shared chunk/cache/writeback engine without a FUSE mount.
// Share one File between users of an inode so unstaged writes remain coherent.
// The owner must stop using the File before closing its FileSystem.
type File struct {
	mu     sync.RWMutex
	h      *Handle
	closed bool

	// directSnapshot records the one explicit pre-drain proof that the direct
	// immutable publish path may consume. Generic external publication keeps
	// its independent pre-drain even when the handle already looks durable.
	directSnapshotGeneration uint64
	directSnapshotVersion    string
	directSnapshotValid      bool
	// directSnapshotEntry is the owned entry image that produced
	// directSnapshotVersion (Namespace.Get already returns a deep copy). A
	// structural match proves the version without re-encoding the whole inode,
	// which costs time proportional to the chunk count on every commit.
	directSnapshotEntry meta.Entry
}

func (f *FileSystem) ChunkSize() int { return f.splitter.Size }

// Namespace is the authoritative metadata view shared by storage frontends.
func (f *FileSystem) Namespace() *meta.Namespace { return f.namespace }

func (f *FileSystem) OpenFile(ctx context.Context, parent uint64, name string) (*File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entry, err := f.namespace.LookupAttr(parent, name)
	if err != nil {
		return nil, err
	}
	if err := regularFileError(entry.Kind); err != nil {
		return nil, err
	}
	h, err := f.Open(entry.Inode)
	if err != nil {
		return nil, err
	}
	return &File{h: h}, nil
}

// registerOpenLocked publishes one handle while topologyMu is held for reading.
// The write-side topology lock cannot remove or reap the inode until refs is
// visible. A newly created inode cannot already have a different cached name,
// but an earlier open of a concurrently published entry may have registered the
// same handle.
func (f *FileSystem) registerOpenLocked(inode uint64, name string) (*File, bool) {
	f.openMu.Lock()
	defer f.openMu.Unlock()
	if f.openHandles == nil {
		f.openHandles = make(map[uint64]*Handle)
	}
	h := f.openHandles[inode]
	fresh := h == nil
	if fresh {
		h = &Handle{fs: f, inode: inode, name: name}
		f.openHandleCount.Add(1)
		f.openHandles[inode] = h
	}
	h.refs++
	return &File{h: h}, fresh
}

// CreateFile creates a sparse file and publishes its first open handle as one
// topology operation. Holding topologyMu for reading from before the dentry is
// committed through handle registration prevents rename, unlink or inode
// removal from splitting a create into a committed name followed by a failed
// name lookup. Quota reserves the prospective inode before the transaction, and
// the inode, dentry and requested logical size publish together; a separate
// size Modify would add a second durable metadata round trip for the same
// visible result. Other opens may proceed concurrently; only topology writers
// wait for this short metadata transaction.
func (f *FileSystem) CreateFile(ctx context.Context, parent uint64, name string, size int64) (*File, error) {
	if size < 0 {
		return nil, syscall.EINVAL
	}
	if err := f.checkFileSize(size); err != nil {
		return nil, err
	}
	// Lock order: topology first, then the quota barrier. A topology writer
	// (the orphan reaper) can hold topologyMu and then wait for a handle or
	// staging lock, while a writeback error path holds that lock and calls
	// reconcileQuota. Acquiring quotaSync before topologyMu here would close
	// that cycle.
	f.topologyMu.RLock()
	defer f.topologyMu.RUnlock()
	f.quotaSync.RLock()
	defer f.quotaSync.RUnlock()
	var admitted uint64
	entry, err := f.namespace.CreateSizedAdmitted(ctx, parent, name, 0o600, 0, 0, size, func(entry meta.Entry) error {
		if err := f.quota.BeginCreate(entry.Inode, size); err != nil {
			return err
		}
		admitted = entry.Inode
		return nil
	})
	if err != nil {
		if admitted != 0 {
			f.quota.AbortCreate(admitted)
		}
		return nil, err
	}
	f.quota.CommitCreate(entry.Inode)
	file, fresh := f.registerOpenLocked(entry.Inode, name)
	// The namespace already published the name before this Handle was
	// registered. A concurrent open can therefore share it and write before
	// this caller finishes. Only a fresh, still-unmodified Handle may inherit
	// the replicated create's exact empty-file barrier.
	capability, replicated := f.namespace.Store().Engine.(meta.DurableReplicatedCommitter)
	markCreatedDurable(file.h, fresh, replicated && capability.DurableReplicatedCommit())
	return file, nil
}

func (f *File) Inode() uint64 { return f.h.inode }

// Stat includes this File's buffered writes, even without a raw writeback cache.
// Chunk references are omitted so checking the size does not copy a manifest.
func (f *File) Stat(ctx context.Context) (meta.Entry, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return meta.Entry{}, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return meta.Entry{}, err
	}
	f.h.opMu.RLock()
	defer f.h.opMu.RUnlock()
	entry, err := f.h.fs.Attr(f.h.inode)
	if err != nil {
		return meta.Entry{}, err
	}
	return entry, nil
}

// SetAttr orders attribute changes against this File's pending writes. Callers
// sharing an inode must share the File rather than modifying metadata directly.
func (f *File) SetAttr(ctx context.Context, update AttrUpdate) (meta.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return meta.Entry{}, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return meta.Entry{}, err
	}
	if update.Size != nil {
		if err := f.h.fs.checkFileSize(*update.Size); err != nil {
			return meta.Entry{}, err
		}
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	if f.h.fs.staging == nil {
		// Unstaged handles own mutable manifests. Finish them before resizing or
		// changing attributes, then reload instead of republishing stale fields.
		if err := f.sync(ctx, true); err != nil {
			return meta.Entry{}, err
		}
	}
	entry, err := f.h.fs.setAttrWithHistory(ctx, f.h.inode, update)
	if err != nil {
		return meta.Entry{}, err
	}
	f.h.markDirty()
	if f.h.fs.staging == nil {
		f.h.mu.Lock()
		f.h.entryLoaded = false
		f.h.mu.Unlock()
	}
	return entry, nil
}

// Truncate changes the logical size, preserving pending writes before the new
// end and making any extension read as zero. It does not change a user's offset.
func (f *File) Truncate(ctx context.Context, size int64) error {
	_, err := f.SetAttr(ctx, AttrUpdate{Size: &size})
	return err
}

func (f *File) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	result, status := f.h.Read(ctx, p, off)
	if status != 0 {
		return 0, status
	}
	defer result.Done()
	data, code := result.Bytes(p)
	if code != 0 {
		return 0, syscall.Errno(code)
	}
	n := copy(p, data)
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *File) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, status := f.h.Write(ctx, p, off)
	if status != 0 {
		return int(n), status
	}
	return int(n), nil
}

// Sync makes all writes on this shared file durable. backend=false may stop
// at recoverable local raw storage; backend=true also waits for encoding/upload.
// Config.SyncBackend establishes a minimum that backend=false cannot weaken.
func (f *File) Sync(ctx context.Context, backend bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	return f.sync(ctx, backend)
}

func (f *File) sync(ctx context.Context, backend bool) error {
	engine := f.h.fs
	backend = backend || engine.syncBackend
	if f.h.syncSatisfied(backend) {
		return nil
	}
	generation := f.h.dirtyGeneration.Load()
	if err := engine.syncHistoryJournal(ctx, backend); err != nil {
		return err
	}
	if err := f.syncData(ctx, backend); err != nil {
		return err
	}
	f.h.markDurableAt(generation, backend)
	return nil
}

func (f *File) syncData(ctx context.Context, backend bool) error {
	engine := f.h.fs
	backend = backend || engine.syncBackend
	if engine.staging != nil {
		return f.h.flushStaged(ctx, true, backend)
	}
	if err := f.h.flush(ctx); err != nil {
		return err
	}
	if s, ok := engine.namespace.Store().Engine.(meta.Syncer); ok {
		return s.Sync(ctx)
	}
	return nil
}

// Discard makes a range read as zero. Whole chunks lose their mappings;
// partial chunks retain bytes outside the discarded range. It never deletes
// shared immutable backend objects. Durability is established by Sync.
func (f *File) Discard(ctx context.Context, off, length int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || off < 0 || length < 0 {
		return syscall.EINVAL
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	if length == 0 {
		return nil
	}
	if f.h.fs.history != nil {
		engine := f.h.fs
		engine.history.topology.Lock()
		defer engine.history.topology.Unlock()
		if err := engine.checkpointHistoryJournalLocked(ctx); err != nil {
			return err
		}
		if err := f.h.flush(ctx); err != nil {
			return err
		}
		if _, err := engine.recordHistory(ctx, f.Inode(), "discard", "", off, length); err != nil {
			return err
		}
		if err := f.discard(ctx, off, length); err != nil {
			return err
		}
		if err := f.h.flush(ctx); err != nil {
			return err
		}
		// The history mutation is accepted before its durability barrier; keep
		// the handle dirty if that barrier fails so Close cannot skip recovery.
		f.h.markDirty()
		if err := engine.syncHistoryMetadata(ctx); err != nil {
			return err
		}
		return nil
	}
	if err := f.discard(ctx, off, length); err != nil {
		return err
	}
	f.h.markDirty()
	return nil
}

func (f *File) discard(ctx context.Context, off, length int64) error {
	h := f.h
	engine := h.fs
	// Finish local raw publications before removing refs. Background encoders
	// replace refs with compare-and-swap, so they cannot resurrect a hole.
	if err := f.syncData(ctx, false); err != nil {
		return err
	}
	entry, _, err := engine.namespace.GetChunk(f.Inode(), -1)
	if err != nil {
		return err
	}
	if off > entry.Size || length > entry.Size-off {
		return syscall.EINVAL
	}
	cs := int64(engine.splitter.Size)
	end := off + length
	first := off / cs
	if off%cs != 0 {
		first++
	}
	last := end / cs
	if end == entry.Size && end%cs != 0 {
		last++ // a full final short chunk can also be discarded
	}
	if last > first {
		retired, err := engine.namespace.ClearChunks(ctx, entry.Inode, int(first), int(last-first))
		if err != nil {
			return err
		}
		for _, ref := range retired {
			engine.retireStaged(ref)
		}
		if engine.staging == nil {
			h.mu.Lock()
			for i := int(first); i < int(last) && i < len(h.entry.Chunks); i++ {
				h.entry.Chunks[i] = chunk.Ref{}
			}
			h.mu.Unlock()
		}
	}
	// At most two partial chunks need a read/modify/write. A range wholly
	// inside one chunk is handled once by the first branch.
	if off < end && (off%cs != 0 || first >= last) {
		to := end
		if boundary := (off/cs + 1) * cs; to > boundary {
			to = boundary
		}
		if err := h.writeBuffered(ctx, make([]byte, int(to-off)), off); err != nil {
			return err
		}
		off = to
	}
	if end%cs != 0 && end != entry.Size && off < end && end/cs >= first {
		start := end / cs * cs
		if start < off {
			start = off
		}
		return h.writeBuffered(ctx, make([]byte, int(end-start)), start)
	}
	return nil
}

// Close waits for backend persistence. A failed close may be retried.
func (f *File) Close(ctx context.Context) error {
	return f.close(ctx, true)
}

// CloseLocal closes the handle after its data and metadata are recoverable.
// With a raw cache, encoding and backend uploads remain owned by FileSystem;
// without that cache or with Config.SyncBackend this waits for the backend.
// A failed close may be retried.
func (f *File) CloseLocal(ctx context.Context) error {
	return f.close(ctx, false)
}

func (f *File) close(ctx context.Context, backend bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.h.opMu.Lock()
	defer f.h.opMu.Unlock()
	if err := f.sync(ctx, backend); err != nil {
		return err
	}
	if err := f.h.closeReference(ctx); err != nil {
		return err
	}
	f.closed = true
	return nil
}
