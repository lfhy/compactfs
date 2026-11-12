package core

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// All handles of an inode share the mutable tail. Sealed chunks belong to the
// disk cache, so a slow encoder cannot accumulate raw buffers in this map.
type stagedFile struct {
	mu         sync.Mutex
	loaded     bool
	size       int64
	modTime    time.Time
	writeStamp meta.WriteStamp
	lastWrite  time.Time
	pending    map[int]*pendingChunk
	active     map[int]*pendingChunk
	jobs       map[*pendingChunk]struct{}
	firstErr   error
	removed    bool
}

func (f *FileSystem) stagedFile(inode uint64) *stagedFile {
	f.stagedMu.RLock()
	state := f.stagedFiles[inode]
	f.stagedMu.RUnlock()
	if state != nil {
		return state
	}
	f.stagedMu.Lock()
	defer f.stagedMu.Unlock()
	state = f.stagedFiles[inode]
	if state == nil {
		state = &stagedFile{pending: make(map[int]*pendingChunk), active: make(map[int]*pendingChunk), jobs: make(map[*pendingChunk]struct{})}
		f.stagedFiles[inode] = state
	}
	return state
}

func (f *FileSystem) forgetStagedFile(inode uint64, state *stagedFile) {
	f.stagedMu.Lock()
	if f.stagedFiles[inode] == state {
		delete(f.stagedFiles, inode)
	}
	f.stagedMu.Unlock()
}

func (f *FileSystem) stagedEntry(state *stagedFile, inode uint64) (meta.Entry, error) {
	entry, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return meta.Entry{}, err
	}
	if !state.loaded {
		state.size = entry.Size
		state.modTime = entry.ModTime
		state.loaded = true
	}
	return f.namespace.AttrWithWrite(inode, state.size, state.writeStamp)
}

func (f *FileSystem) writeStaged(ctx context.Context, inode uint64, data []byte, off int64) error {
	if off < 0 || off > math.MaxInt64-int64(len(data)) {
		return syscall.EINVAL
	}
	if len(data) == 0 {
		return nil
	}
	state := f.stagedFile(inode)
	state.mu.Lock()
	jobs, err := f.writeStagedLocked(ctx, state, inode, data, off)
	state.mu.Unlock()
	submitErr := f.submitRawStaged(ctx, state, inode, jobs)
	if err != nil {
		return err
	}
	return submitErr
}

func (f *FileSystem) writeStagedLocked(ctx context.Context, state *stagedFile, inode uint64, data []byte, off int64) ([]*pendingChunk, error) {
	if state.firstErr != nil {
		return nil, state.firstErr
	}
	entry, _, err := f.namespace.GetChunk(inode, -1)
	if err != nil {
		return nil, err
	}
	if !state.loaded {
		state.loaded = true
		state.size = entry.Size
		state.modTime = entry.ModTime
	}
	if entry.Kind != meta.KindFile {
		return nil, syscall.EISDIR
	}
	end := off + int64(len(data))
	newSize := state.size
	if end > newSize {
		newSize = end
	}
	if err := f.quota.Grow(inode, newSize); err != nil {
		return nil, err
	}
	chunkSize := int64(f.splitter.Size)
	first, last := int(off/chunkSize), int((end-1)/chunkSize)
	for index := first; index <= last; index++ {
		pending := state.pending[index]
		if pending == nil {
			var err error
			pending, err = f.rawForStagedWrite(ctx, state, inode, index)
			if err != nil {
				f.quota.Reconcile(f.namespace.Snapshot())
				return nil, err
			}
			state.pending[index] = pending
			f.stagedBuffers.Add(1)
			f.stagedMutable.Add(1)
		}
		start := int64(index) * chunkSize
		from, to := off, end
		if from < start {
			from = start
		}
		if to > start+chunkSize {
			to = start + chunkSize
		}
		copy(pending.raw[from-start:to-start], data[from-off:to-off])
		markStagedWritten(pending, int(from-start), int(to-start))
	}
	state.size = newSize
	state.writeStamp = f.namespace.NewWriteStamp()
	state.modTime = state.writeStamp.ModTime
	state.lastWrite = time.Now()
	// Async direct I/O can deliver sequential requests out of order. Seal a
	// chunk only once all of its bytes have been written, or on memory pressure;
	// a later-offset request is not evidence that earlier writes are complete.
	var jobs []*pendingChunk
	for index, pending := range state.pending {
		complete := len(pending.coverage) == 1 && pending.coverage[0].Start == 0 && pending.coverage[0].End == f.splitter.Size
		if complete || f.stagedMutable.Load() >= f.stagedBufferLimit {
			job, err := f.sealStaged(ctx, state, index)
			if err != nil {
				return jobs, err
			}
			if job != nil {
				jobs = append(jobs, job)
			}
		}
	}
	return jobs, nil
}

func markStagedWritten(pending *pendingChunk, from, to int) {
	spans := pending.coverage
	first := 0
	for first < len(spans) && spans[first].End < from {
		first++
	}
	end := first
	for end < len(spans) && spans[end].Start <= to {
		if spans[end].Start < from {
			from = spans[end].Start
		}
		if spans[end].End > to {
			to = spans[end].End
		}
		end++
	}
	if first == end {
		spans = append(spans, chunk.Span{})
		copy(spans[first+1:], spans[first:])
	} else {
		copy(spans[first+1:], spans[end:])
		spans = spans[:len(spans)-(end-first)+1]
	}
	spans[first] = chunk.Span{Start: from, End: to}
	pending.coverage = spans
}

func (f *FileSystem) sealStaged(ctx context.Context, state *stagedFile, index int) (*pendingChunk, error) {
	pending := state.pending[index]
	if pending == nil {
		return nil, nil
	}
	size := state.size - int64(index*f.splitter.Size)
	if size > int64(f.splitter.Size) {
		size = int64(f.splitter.Size)
	}
	if size <= 0 {
		return nil, nil
	}
	if err := f.prepareStaged(ctx, pending, int(size)); err != nil {
		return nil, err
	}
	pending.rawSize = size
	pending.done = make(chan struct{})
	delete(state.pending, index)
	f.stagedMutable.Add(-1)
	state.active[index] = pending
	state.jobs[pending] = struct{}{}
	return pending, nil
}

func (f *FileSystem) persistStaged(ctx context.Context, state *stagedFile, inode uint64, index int, ref *chunk.Ref) error {
	update := meta.FileChunkUpdate{Size: state.size, ModTime: state.modTime, WriteStamp: state.writeStamp, PreserveTimes: state.writeStamp == (meta.WriteStamp{}), Count: int((state.size + int64(f.splitter.Size) - 1) / int64(f.splitter.Size)), Index: -1}
	if ref != nil {
		update.Index = index
		update.Ref = *ref
	}
	retired, err := f.namespace.UpdateFileChunk(ctx, inode, update)
	if err != nil {
		return err
	}
	for _, old := range retired {
		f.retireStaged(old)
	}
	return nil
}

func (f *FileSystem) flushStagedLocked(ctx context.Context, state *stagedFile, inode uint64) ([]*pendingChunk, error) {
	if state.firstErr != nil {
		return nil, state.firstErr
	}
	if !state.loaded {
		return nil, nil
	}
	var jobs []*pendingChunk
	for index := range state.pending {
		job, err := f.sealStaged(ctx, state, index)
		if err != nil {
			return jobs, err
		}
		if job != nil {
			jobs = append(jobs, job)
		}
	}
	return jobs, f.persistStaged(ctx, state, inode, 0, nil)
}

func (h *Handle) flushStaged(ctx context.Context, durable, backend bool) error {
	f := h.fs
	inode := h.inode
	f.stagedMu.RLock()
	state := f.stagedFiles[inode]
	f.stagedMu.RUnlock()
	if state != nil {
		state.mu.Lock()
		jobs, err := f.flushStagedLocked(ctx, state, inode)
		state.mu.Unlock()
		submitErr := f.submitRawStaged(ctx, state, inode, jobs)
		if err != nil {
			return err
		}
		if submitErr != nil {
			return submitErr
		}
		if durable {
			if err := f.waitRawStaged(ctx, state); err != nil {
				return err
			}
		}
	}
	// Recovery queues durable raw without creating an in-memory write state.
	// Missing mutable state does not weaken metadata or backend confirmation.
	if durable {
		if err := f.syncStagedMetadata(ctx); err != nil {
			return err
		}
	}
	if backend {
		if err := f.stagedQueue.wait(ctx, inode); err != nil {
			return err
		}
		return f.syncStagedMetadata(ctx)
	}
	return nil
}

// Sync flushes all mutable tails and waits for backend completion. Ordinary
// fsync in local mode stops at the durable NVMe cache instead.
func (f *FileSystem) Sync(ctx context.Context) error {
	if f.history != nil && f.history.journal != nil {
		return f.syncHistoryJournal(ctx, true)
	}
	return f.syncBackendData(ctx)
}

func (f *FileSystem) syncBackendData(ctx context.Context) error {
	if f.staging == nil {
		return errors.New("backend sync requires the raw writeback cache; use file fsync when writeback is disabled")
	}
	if err := f.flushAllStaged(ctx); err != nil {
		return err
	}
	if err := f.waitAllRawStaged(ctx); err != nil {
		return err
	}
	if err := f.syncStagedMetadata(ctx); err != nil {
		return err
	}
	if err := f.stagedQueue.wait(ctx, 0); err != nil {
		return err
	}
	return f.syncStagedMetadata(ctx)
}

func (f *FileSystem) flushAllStaged(ctx context.Context) error {
	f.stagedMu.Lock()
	states := make(map[uint64]*stagedFile, len(f.stagedFiles))
	for inode, state := range f.stagedFiles {
		states[inode] = state
	}
	f.stagedMu.Unlock()
	for inode, state := range states {
		state.mu.Lock()
		jobs, err := f.flushStagedLocked(ctx, state, inode)
		state.mu.Unlock()
		submitErr := f.submitRawStaged(ctx, state, inode, jobs)
		if err != nil && !errors.Is(err, meta.ErrNotFound) {
			return err
		}
		if submitErr != nil {
			return submitErr
		}
	}
	return nil
}

func (h *Handle) readStaged(ctx context.Context, dest []byte, off int64, borrow bool) (ReadResult, error) {
	f := h.fs
	f.stagedMu.RLock()
	state := f.stagedFiles[h.inode]
	var result ReadResult
	var ranges []readRange
	var err error
	if state != nil {
		f.stagedMu.RUnlock()
		state.mu.Lock()
		result, ranges, err = h.planStagedReadLocked(ctx, state, dest, off)
		state.mu.Unlock()
	} else {
		// A first writer must publish its state before modifying the inode.
		// Keep it out until this clean read has fixed every reference/raw FD;
		// otherwise one plan could mix old references with new mutable data.
		// Other clean readers share the lock. Backend I/O happens below it.
		var transient stagedFile
		result, ranges, err = h.planStagedReadLocked(ctx, &transient, dest, off)
		f.stagedMu.RUnlock()
	}
	if err != nil {
		closeReadRanges(ranges)
		return nil, err
	}
	if len(ranges) == 0 {
		return result, nil
	}
	return h.finishReadResult(ctx, result, ranges, h.sequentialRead(off, result.Size()), borrow)
}

func (h *Handle) planStagedReadLocked(ctx context.Context, state *stagedFile, dest []byte, off int64) (ReadResult, []readRange, error) {
	f := h.fs
	inode := h.inode
	index := int(off / int64(f.splitter.Size))
	entry, ref, err := f.namespace.GetChunk(inode, index)
	if err != nil {
		return nil, nil, err
	}
	if !state.loaded {
		state.size, state.modTime, state.loaded = entry.Size, entry.ModTime, true
	}
	if off >= state.size || len(dest) == 0 {
		return readResultData(nil), nil, nil
	}
	want := int64(len(dest))
	if want > state.size-off {
		want = state.size - off
	}
	chunkOff := off % int64(f.splitter.Size)
	if chunkOff+want <= int64(f.splitter.Size) && state.pending[index] == nil && state.active[index] == nil {
		if ref.Hash != "" && chunkOff+want <= ref.RawSize {
			file, found, err := f.staging.OpenChunk(ref.Hash)
			if err != nil {
				return nil, nil, err
			}
			if found {
				return &FileReadResult{File: file, Offset: chunkOff, Length: int(want)}, nil, nil
			}
		}
	}
	result := dest[:int(want)]
	var ranges []readRange
	for len(result) > 0 {
		index, within := int(off/int64(f.splitter.Size)), int(off%int64(f.splitter.Size))
		count := f.splitter.Size - within
		if count > len(result) {
			count = len(result)
		}
		if pending := state.pending[index]; pending != nil {
			if err := f.prepareStaged(ctx, pending, within+count); err != nil {
				return nil, ranges, err
			}
			copyReadRange(result[:count], pending.raw, within)
		} else if active := state.active[index]; active != nil {
			copyReadRange(result[:count], active.raw[:active.rawSize], within)
		} else {
			_, ref, err := f.namespace.GetChunk(inode, index)
			if err != nil {
				return nil, ranges, err
			}
			if ref.Hash == "" {
				clear(result[:count])
			} else {
				// Pin the raw inode before releasing the file lock. Eviction or a
				// concurrent replacement can unlink its name without changing this fd.
				file, found, err := f.staging.OpenChunk(ref.Hash)
				if err != nil {
					return nil, ranges, err
				}
				if !found && ref.Codec == chunk.StagedCodec {
					_, latest, lookupErr := f.namespace.GetChunk(inode, index)
					if lookupErr != nil {
						return nil, ranges, lookupErr
					}
					if latest.Hash != ref.Hash || latest.Codec == chunk.StagedCodec {
						return nil, ranges, errors.New("dirty raw chunk missing from writeback cache")
					}
					ref = latest
				}
				ranges = append(ranges, readRange{dest: result[:count], within: within, index: index, ref: ref, file: file})
			}
		}
		result = result[count:]
		off += int64(count)
	}
	return readResultData(dest[:int(want)]), ranges, nil
}

func (f *FileSystem) readStagedChunk(ref chunk.Ref) ([]byte, bool, error) {
	file, found, err := f.staging.OpenChunk(ref.Hash)
	if err != nil || !found {
		return nil, found, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, int64(f.splitter.Size)+1))
	if err == nil && int64(len(data)) != ref.RawSize {
		err = errors.New("raw writeback chunk size mismatch")
	}
	return data, true, err
}
