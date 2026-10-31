package fs

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/metadata"
)

// All handles of an inode share the mutable tail. Sealed chunks belong to the
// disk cache, so a slow encoder cannot accumulate raw buffers in this map.
type stagedFile struct {
	mu        sync.Mutex
	loaded    bool
	size      int64
	modTime   time.Time
	lastWrite time.Time
	pending   map[int]*pendingChunk
	active    map[int]*pendingChunk
	jobs      map[*pendingChunk]struct{}
	firstErr  error
}

func (f *FileSystem) stagedFile(inode uint64) *stagedFile {
	f.stagedMu.Lock()
	defer f.stagedMu.Unlock()
	state := f.stagedFiles[inode]
	if state == nil {
		state = &stagedFile{pending: make(map[int]*pendingChunk), active: make(map[int]*pendingChunk), jobs: make(map[*pendingChunk]struct{})}
		f.stagedFiles[inode] = state
	}
	return state
}

func (f *FileSystem) stagedEntry(state *stagedFile, inode uint64) (metadata.Entry, error) {
	entry, err := f.namespace.Get(inode)
	if err != nil {
		return metadata.Entry{}, err
	}
	if !state.loaded {
		state.size = entry.Size
		state.modTime = entry.ModTime
		state.loaded = true
	}
	entry.Size = state.size
	entry.ModTime = state.modTime
	return entry, nil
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
	if entry.Kind != metadata.KindFile {
		return nil, syscall.EISDIR
	}
	end := off + int64(len(data))
	newSize := state.size
	if end > newSize {
		newSize = end
	}
	if err := f.quota.grow(inode, newSize); err != nil {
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
				f.quota.reconcile(f.namespace.Snapshot())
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
	state.modTime = time.Now().UTC()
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
	update := metadata.FileChunkUpdate{Size: state.size, ModTime: state.modTime, Count: int((state.size + int64(f.splitter.Size) - 1) / int64(f.splitter.Size)), Index: -1}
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
	f := h.node.FS
	inode := h.node.Entry.Inode
	state := f.stagedFile(inode)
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
		if err != nil && !errors.Is(err, metadata.ErrNotFound) {
			return err
		}
		if submitErr != nil {
			return submitErr
		}
	}
	return nil
}

// Cached file results expose Seekable so go-fuse can splice raw ranges from
// their fd. Done closes the fd only after the kernel reply has consumed it.
type stagedReadResult struct {
	fuse.ReadResult
	file *os.File
	off  int64
	size int
}

func (r *stagedReadResult) Seekable() (uintptr, int64, int) { return r.file.Fd(), r.off, r.size }
func (r *stagedReadResult) Done()                           { r.ReadResult.Done(); _ = r.file.Close() }

func (h *Handle) readStaged(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, error) {
	f := h.node.FS
	state := f.stagedFile(h.node.Entry.Inode)
	state.mu.Lock()
	result, ranges, err := h.planStagedReadLocked(ctx, state, dest, off)
	state.mu.Unlock()
	if err != nil {
		closeReadRanges(ranges)
		return nil, err
	}
	if len(ranges) == 0 {
		return result, nil
	}
	if err := h.finishRead(ctx, ranges, h.sequentialRead(off, result.Size())); err != nil {
		return nil, err
	}
	return result, nil
}

func (h *Handle) planStagedReadLocked(ctx context.Context, state *stagedFile, dest []byte, off int64) (fuse.ReadResult, []readRange, error) {
	f := h.node.FS
	inode := h.node.Entry.Inode
	index := int(off / int64(f.splitter.Size))
	entry, ref, err := f.namespace.GetChunk(inode, index)
	if err != nil {
		return nil, nil, err
	}
	if !state.loaded {
		state.size, state.modTime, state.loaded = entry.Size, entry.ModTime, true
	}
	if off >= state.size || len(dest) == 0 {
		return fuse.ReadResultData(nil), nil, nil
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
				return &stagedReadResult{ReadResult: fuse.ReadResultFd(file.Fd(), chunkOff, int(want)), file: file, off: chunkOff, size: int(want)}, nil, nil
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
	return fuse.ReadResultData(dest[:int(want)]), ranges, nil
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

func (n *Node) setattrStaged(ctx context.Context, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	f := n.FS
	state := f.stagedFile(n.Entry.Inode)
	state.mu.Lock()
	jobs, status := n.setattrStagedLocked(ctx, state, in, out)
	state.mu.Unlock()
	err := f.submitRawStaged(ctx, state, n.Entry.Inode, jobs)
	if status != 0 {
		return status
	}
	return errno(err)
}

func (n *Node) setattrStagedLocked(ctx context.Context, state *stagedFile, in *fuse.SetAttrIn, out *fuse.AttrOut) ([]*pendingChunk, syscall.Errno) {
	f := n.FS
	var jobs []*pendingChunk
	entry, err := f.stagedEntry(state, n.Entry.Inode)
	if err != nil {
		return nil, errno(err)
	}
	if size, ok := in.GetSize(); ok {
		if entry.Kind != metadata.KindFile {
			return nil, syscall.EISDIR
		}
		if size > math.MaxInt64 {
			return nil, syscall.EFBIG
		}
		if err := f.quota.set(entry.Inode, int64(size)); err != nil {
			return nil, errno(err)
		}
		if int64(size) < state.size {
			count := int((int64(size) + int64(f.splitter.Size) - 1) / int64(f.splitter.Size))
			if count > 0 && int64(size)%int64(f.splitter.Size) != 0 {
				index := count - 1
				pending := state.pending[index]
				if pending == nil {
					pending, err = f.rawForStagedWrite(ctx, state, entry.Inode, index)
					if err != nil {
						return nil, errno(err)
					}
					state.pending[index] = pending
					f.stagedBuffers.Add(1)
					f.stagedMutable.Add(1)
				}
				tail := int(int64(size) % int64(f.splitter.Size))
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
		state.size = int64(size)
		state.modTime = time.Now().UTC()
		jobs, err = f.flushStagedLocked(ctx, state, entry.Inode)
		if err != nil {
			return jobs, errno(err)
		}
	}
	updated, err := f.namespace.Modify(ctx, entry.Inode, func(current *metadata.Entry) error {
		if mode, ok := in.GetMode(); ok {
			current.Mode = mode
		}
		if uid, ok := in.GetUID(); ok {
			current.UID = uid
		}
		if gid, ok := in.GetGID(); ok {
			current.GID = gid
		}
		if modTime, ok := in.GetMTime(); ok {
			state.modTime = modTime
			current.ModTime = modTime
		}
		return nil
	})
	if err != nil {
		return jobs, errno(err)
	}
	updated.Size = state.size
	updated.ModTime = state.modTime
	fillAttr(&out.Attr, updated)
	return jobs, 0
}
