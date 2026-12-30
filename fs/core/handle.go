package core

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
)

// Handle is the inode's shared mutable I/O state. Each successful Open borrows
// one reference and must Release once; other opens remain usable. Use DataFile
// when per-descriptor close state is needed. The engine owns pending jobs.
type Handle struct {
	fs     *FileSystem
	inode  uint64
	name   string
	mu     sync.Mutex
	metaMu sync.Mutex
	opMu   sync.RWMutex
	refs   int // guarded by FileSystem.openMu; zero for internal borrowed helpers
	// Concurrent FUSE writes may enter the same handle. A read lock keeps
	// them from waiting behind one another just to establish the write/flush
	// ordering; Flush takes the exclusive side and waits for all active writes.
	flushMu     sync.RWMutex
	readMu      sync.Mutex
	readSeen    bool
	readEnd     int64
	entry       meta.Entry
	entryLoaded bool
	writeStamp  meta.WriteStamp
	pending     map[int]*pendingChunk
	active      map[int]*pendingChunk
	jobs        map[*pendingChunk]struct{}
	firstErr    error
	// dirtyGeneration advances for every mutation which must be covered by a
	// subsequent close/sync. durableGeneration records the generation covered
	// by the last successful sync; keeping this on the shared Handle lets a
	// second File view the same durability boundary without issuing a redundant
	// metadata/backend sync.
	dirtyGeneration   atomic.Uint64
	durableGeneration atomic.Uint64
	durableBackend    atomic.Bool
	durableValid      atomic.Bool
	// createdDirectSnapshot stores the exact dirty generation (plus one; zero
	// means absent) whose empty-file create barrier is still reusable. A
	// boolean is insufficient because a concurrent open may write after the
	// creating caller has already decided to mark the create durable.
	createdDirectSnapshot atomic.Uint64
}

func (h *Handle) markDirty() {
	h.dirtyGeneration.Add(1)
	h.durableBackend.Store(false)
	h.durableValid.Store(false)
	h.createdDirectSnapshot.Store(0)
}

// invalidateDurability forces the next explicit sync to re-establish its
// boundary without inventing a new data generation. External metadata
// publication uses this before its pre-drain: that operation is an explicit
// health/durability barrier even when the current bytes were already synced.
func (h *Handle) invalidateDurability() {
	h.durableValid.Store(false)
	h.createdDirectSnapshot.Store(0)
}

func (h *Handle) markCreatedDirectSnapshot(generation uint64) {
	h.createdDirectSnapshot.Store(generation + 1)
}

func (h *Handle) takeCreatedDirectSnapshot() (uint64, bool) {
	encoded := h.createdDirectSnapshot.Swap(0)
	if encoded == 0 {
		return 0, false
	}
	return encoded - 1, true
}

// markCreatedDurable records only the empty-file barrier that a create has
// already applied and natively synced. An open through the newly published
// name may share this Handle before the creating caller gets here. If that open
// has mutated the inode, or this caller did not allocate the Handle, the create
// barrier no longer covers the observed state and the ordinary sync/proof path
// remains mandatory.
func markCreatedDurable(h *Handle, fresh, replicated bool) {
	if !replicated {
		h.markDirty()
		return
	}
	if !fresh || h.dirtyGeneration.Load() != 0 {
		return
	}
	h.markDurableAt(0, true)
	h.markCreatedDirectSnapshot(0)
}

func (h *Handle) markDurableAt(generation uint64, backend bool) {
	if h.dirtyGeneration.Load() != generation {
		h.durableValid.Store(false)
		return
	}
	h.durableGeneration.Store(generation)
	h.durableValid.Store(true)
	if backend {
		h.durableBackend.Store(true)
	}
}

func (h *Handle) syncSatisfied(backend bool) bool {
	if !h.durableValid.Load() {
		return false
	}
	if h.durableGeneration.Load() != h.dirtyGeneration.Load() {
		return false
	}
	return !backend || h.durableBackend.Load()
}

func (h *Handle) Read(ctx context.Context, dest []byte, off int64) (ReadResult, syscall.Errno) {
	return h.read(ctx, dest, off, false)
}

func (h *Handle) read(ctx context.Context, dest []byte, off int64, borrow bool) (ReadResult, syscall.Errno) {
	h.opMu.RLock()
	defer h.opMu.RUnlock()
	d := h.fs.diag
	started := time.Now()
	if d != nil {
		d.fuseOperations.Add(1)
		d.readOperations.Add(1)
		defer func() { d.readNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	if off < 0 {
		h.fs.recordHandleError("read", h, syscall.EINVAL)
		return readResultData(nil), syscall.EINVAL
	}
	if h.fs.staging != nil {
		result, err := h.readStaged(ctx, dest, off, borrow)
		if err != nil {
			h.fs.recordHandleError("read", h, err)
			return readResultData(nil), RequestErrno(ctx, err)
		}
		if d != nil {
			d.readBytes.Add(int64(result.Size()))
		}
		return result, 0
	}
	result, err := h.readUnstagedResult(ctx, dest, off, borrow)
	if err != nil {
		h.fs.recordHandleError("read", h, err)
		return readResultData(nil), RequestErrno(ctx, err)
	}
	if d != nil {
		d.readBytes.Add(int64(result.Size()))
	}
	return result, 0
}

func (h *Handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	h.opMu.RLock()
	defer h.opMu.RUnlock()
	d := h.fs.diag
	started := time.Now()
	if d != nil {
		d.fuseOperations.Add(1)
		d.writeOperations.Add(1)
		defer func() { d.writeNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	if err := h.fs.checkWriteRange(off, len(data)); err != nil {
		h.fs.recordHandleError("write", h, err)
		return 0, RequestErrno(ctx, err)
	}
	write := h.writeBuffered
	if h.fs.history != nil {
		write = h.writeHistory
	}
	if err := write(ctx, data, off); err != nil {
		h.fs.recordHandleError("write", h, err)
		return 0, RequestErrno(ctx, err)
	}
	if d != nil {
		d.writeBytes.Add(int64(len(data)))
	}
	return uint32(len(data)), 0
}

// readAt snapshots mutable bytes and references under the handle lock, then
// releases it before backend fetch/decode. Decoded data is immutable and shared
// across handles rather than copied into a per-handle scratch buffer.
func (h *Handle) readAt(ctx context.Context, dest []byte, off int64) ([]byte, error) {
	result, err := h.readUnstagedResult(ctx, dest, off, false)
	if err != nil {
		return nil, err
	}
	defer result.Done()
	data, status := result.Bytes(dest)
	if status != 0 {
		return nil, syscall.Errno(status)
	}
	return data, nil
}

func (h *Handle) readUnstagedResult(ctx context.Context, dest []byte, off int64, borrow bool) (ReadResult, error) {
	// 旧引用可能在解锁后继续读取，回收器必须等待本次操作退出。
	if g := h.fs.reclaim; g != nil {
		defer g.leave(g.enter())
	}
	h.mu.Lock()
	data, ranges, err := h.planReadLocked(dest, off)
	h.mu.Unlock()
	if err != nil {
		closeReadRanges(ranges)
		return nil, err
	}
	result := readResultData(data)
	if len(ranges) == 0 {
		return result, nil
	}
	return h.finishReadResult(ctx, result, ranges, h.sequentialRead(off, len(data)), borrow)
}

func (h *Handle) planReadLocked(dest []byte, off int64) ([]byte, []readRange, error) {
	f := h.fs
	entry, _, err := f.namespace.GetChunk(h.inode, -1)
	if err != nil {
		return nil, nil, err
	}
	if len(h.pending) > 0 || len(h.active) > 0 {
		entry.Size = h.entry.Size
	}
	if off >= entry.Size || len(dest) == 0 {
		return dest[:0], nil, nil
	}
	limit := int64(len(dest))
	if entry.Size-off < limit {
		limit = entry.Size - off
	}
	result := dest[:int(limit)]
	var ranges []readRange
	for len(result) > 0 {
		index, within := int(off/int64(f.splitter.Size)), int(off%int64(f.splitter.Size))
		count := f.splitter.Size - within
		if count > len(result) {
			count = len(result)
		}
		if pending := h.pending[index]; pending != nil {
			copyReadRange(result[:count], pending.raw, within)
		} else if active := h.active[index]; active != nil {
			copyReadRange(result[:count], active.raw, within)
		} else {
			_, ref, err := f.namespace.GetChunk(entry.Inode, index)
			if err != nil {
				return nil, ranges, err
			}
			if ref.Hash == "" {
				clear(result[:count])
			} else {
				ranges = append(ranges, readRange{dest: result[:count], within: within, index: index, ref: ref})
			}
		}
		result = result[count:]
		off += int64(count)
	}
	return dest[:int(limit)], ranges, nil
}

func (h *Handle) Flush(ctx context.Context) syscall.Errno {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	started := time.Now()
	if h.fs.diag != nil {
		h.fs.diag.fuseOperations.Add(1)
		h.fs.diag.flushOperations.Add(1)
		defer func() { h.fs.diag.flushNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	// FUSE FLUSH is a per-handle close barrier, not a durability request.
	// Queue dirty chunks here and leave completion/durability to Fsync or the
	// filesystem shutdown path so close-heavy sequential writes stay async.
	if err := h.schedulePending(ctx); err != nil {
		h.fs.recordHandleError("flush", h, err)
		return RequestErrno(ctx, err)
	}
	return 0
}

func (h *Handle) Fsync(ctx context.Context) syscall.Errno {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	if h.syncSatisfied(h.fs.syncBackend) {
		return 0
	}
	generation := h.dirtyGeneration.Load()
	started := time.Now()
	if h.fs.diag != nil {
		h.fs.diag.fuseOperations.Add(1)
		h.fs.diag.fsyncOperations.Add(1)
		defer func() { h.fs.diag.fsyncNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	var syncErr error
	if err := h.fs.syncHistoryJournal(ctx, h.fs.syncBackend); err != nil {
		return RequestErrno(ctx, err)
	}
	if h.fs.staging != nil {
		syncErr = h.flushStaged(ctx, true, h.fs.syncBackend)
	} else {
		syncErr = h.flush(ctx)
	}
	if syncErr != nil {
		h.fs.recordHandleError("fsync", h, syncErr)
		return RequestErrno(ctx, syncErr)
	}
	if h.fs.staging != nil {
		h.markDurableAt(generation, h.fs.syncBackend)
		return 0
	}
	if syncer, ok := h.fs.namespace.Store().Engine.(meta.Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			h.fs.recordHandleError("fsync-metadata", h, err)
			return RequestErrno(ctx, err)
		}
	}
	h.markDurableAt(generation, h.fs.syncBackend)
	return 0
}

func (h *Handle) Release(ctx context.Context) syscall.Errno {
	h.opMu.Lock()
	defer h.opMu.Unlock()
	started := time.Now()
	if h.fs.diag != nil {
		h.fs.diag.fuseOperations.Add(1)
		h.fs.diag.releaseOperations.Add(1)
		defer func() { h.fs.diag.releaseNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	if err := h.schedulePending(ctx); err != nil {
		h.fs.recordHandleError("release", h, err)
		return RequestErrno(ctx, err)
	}
	h.releaseReference()
	return 0
}

func (f *FileSystem) sharedHandle(inode uint64) *Handle {
	f.openMu.Lock()
	defer f.openMu.Unlock()
	return f.openHandles[inode]
}

// markHandleDirty invalidates only the handle whose inode was changed by a
// namespace-side mutation. It avoids turning an unrelated writer's next Close
// into another metadata barrier.
func (f *FileSystem) markHandleDirty(inode uint64) {
	f.openMu.Lock()
	h := f.openHandles[inode]
	f.openMu.Unlock()
	if h != nil {
		h.markDirty()
	}
}

func (h *Handle) releaseReference() {
	h.fs.openMu.Lock()
	defer h.fs.openMu.Unlock()
	if h.fs.openHandles[h.inode] != h || h.refs == 0 {
		return
	}
	h.refs--
	h.forgetIfIdleLocked()
	h.fs.requestOrphanReap()
}

func (h *Handle) forgetIfIdle() {
	h.fs.openMu.Lock()
	defer h.fs.openMu.Unlock()
	h.forgetIfIdleLocked()
}

func (h *Handle) forgetIfIdleLocked() {
	if h.refs != 0 || h.fs.openHandles[h.inode] != h {
		return
	}
	h.mu.Lock()
	idle := len(h.pending) == 0 && len(h.active) == 0 && len(h.jobs) == 0
	h.mu.Unlock()
	if idle {
		h.dropAppend()
		delete(h.fs.openHandles, h.inode)
		h.fs.openHandleCount.Add(-1)
	}
}

func (f *FileSystem) sharedHandleErrors() error {
	f.openMu.Lock()
	defer f.openMu.Unlock()
	var result error
	for _, h := range f.openHandles {
		h.mu.Lock()
		result = errors.Join(result, h.firstErr)
		h.mu.Unlock()
	}
	return result
}
