package core

import (
	"context"
	"math"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// pendingChunk owns one mutable raw chunk until it is handed to a worker. Once
// scheduled, raw is immutable and can be compressed without holding the file
// handle lock.
type pendingChunk struct {
	index     int
	raw       []byte
	mapped    bool
	rawSize   int64
	done      chan struct{}
	ref       chunk.Ref
	err       error
	baseRef   chunk.Ref // immutable old data, loaded only for an unwritten range
	baseInode uint64
	coverage  []chunk.Span
	// initialized is the prefix safe to read. With raw writeback, bytes beyond
	// it are valid only where coverage records a write until gaps are cleared.
	initialized int
}

func (h *Handle) writeBuffered(ctx context.Context, data []byte, off int64) error {
	// 旧引用可能在解锁后继续读取，回收器必须等待本次操作退出。
	if g := h.fs.reclaim; g != nil {
		defer g.leave(g.enter())
	}
	if len(data) != 0 {
		if err := h.fs.checkWriteRange(off, len(data)); err != nil {
			return err
		}
		// The range may be accepted into pending state even if a later queue or
		// encoder step fails. Mark it before doing the state mutation so a failed
		// write cannot make a later Close skip the required recovery barrier.
		h.markDirty()
	}
	if h.fs.staging != nil {
		// Count only the raw admission/submission portion. History writes call
		// writeBuffered and then synchronously flush the staged queue in the same
		// Handle.Write; keeping the count over that flush would make compaction
		// yield forever while the foreground caller waits for it.
		// Refresh the quiet-window timestamp even when this request only fills a
		// partial chunk. Otherwise a background uploader can start in the gap
		// between two small requests before the next chunk is sealed, competing
		// with the foreground raw path on the same NVMe array.
		if len(data) != 0 {
			h.fs.rawLastActivity.Store(time.Now().UnixNano())
		}
		h.fs.foregroundWrites.Add(1)
		err := h.fs.writeStaged(ctx, h.inode, data, off)
		h.fs.foregroundWrites.Add(-1)
		return err
	}
	h.flushMu.RLock()
	defer h.flushMu.RUnlock()
	h.mu.Lock()
	jobs, err := h.writeBufferedLocked(ctx, data, off)
	h.mu.Unlock()
	if err != nil {
		return err
	}
	h.fs.submitJobs(h, jobs)
	return nil
}

func (h *Handle) writeBufferedLocked(ctx context.Context, data []byte, off int64) ([]*pendingChunk, error) {
	if err := h.fs.checkWriteRange(off, len(data)); err != nil {
		return nil, err
	}
	if h.firstErr != nil {
		return nil, h.firstErr
	}
	if len(data) == 0 {
		return nil, nil
	}
	if !h.entryLoaded {
		entry, err := h.fs.namespace.GetDataEntry(h.inode)
		if err != nil {
			return nil, err
		}
		h.entry = entry
		h.writeStamp = meta.WriteStamp{}
		h.entryLoaded = true
	}
	if h.entry.Kind != meta.KindFile {
		return nil, syscall.EISDIR
	}
	end := off + int64(len(data))
	newSize := h.entry.Size
	if end > newSize {
		newSize = end
	}
	if err := h.fs.quota.Grow(h.entry.Inode, newSize); err != nil {
		return nil, err
	}
	chunkSize := int64(h.fs.splitter.Size)
	first := int(off / chunkSize)
	last := int((end - 1) / chunkSize)
	count := int((newSize + chunkSize - 1) / chunkSize)
	for len(h.entry.Chunks) < count {
		h.entry.Chunks = append(h.entry.Chunks, chunk.Ref{})
	}
	if h.pending == nil {
		h.pending = make(map[int]*pendingChunk)
	}
	if h.active == nil {
		h.active = make(map[int]*pendingChunk)
	}
	if h.jobs == nil {
		h.jobs = make(map[*pendingChunk]struct{})
	}

	for index := first; index <= last; index++ {
		pending := h.pending[index]
		var raw []byte
		mapped := false
		if pending != nil {
			raw = pending.raw
		} else {
			var err error
			if off == h.entry.Size && index == first {
				raw = h.takeAppend(ctx, index)
			}
			if raw == nil {
				raw, mapped, err = h.rawForWriteLocked(ctx, index)
			}
			if err != nil {
				h.fs.reconcileQuota()
				return nil, err
			}
			pending = &pendingChunk{index: index, raw: raw, mapped: mapped}
			h.pending[index] = pending
		}
		start := int64(index) * chunkSize
		chunkEnd := start + chunkSize
		if newSize < chunkEnd {
			chunkEnd = newSize
		}
		copyStart := off
		if copyStart < start {
			copyStart = start
		}
		copyEnd := end
		if copyEnd > chunkEnd {
			copyEnd = chunkEnd
		}
		if copyEnd > copyStart {
			rawFrom := copyStart - start
			dataFrom := copyStart - off
			copy(raw[rawFrom:rawFrom+(copyEnd-copyStart)], data[dataFrom:dataFrom+(copyEnd-copyStart)])
		}
	}
	h.entry.Size = newSize
	h.writeStamp = h.fs.namespace.NewWriteStamp()
	h.entry.ModTime, h.entry.ChangeTime = h.writeStamp.ModTime, h.writeStamp.ChangeTime
	// A chunk before the current write range cannot be modified by this write.
	// Scheduling it now lets sequential writes reuse one raw buffer and compress
	// each full chunk once instead of once per FUSE request.
	return h.preparePendingLocked(last, false), nil
}

func (h *Handle) rawForWriteLocked(ctx context.Context, index int) ([]byte, bool, error) {
	if pending := h.pending[index]; pending != nil {
		return pending.raw, pending.mapped, nil
	}
	if active := h.active[index]; active != nil {
		return append([]byte(nil), active.raw...), false, nil
	}
	return h.fs.readChunkForWrite(ctx, h.entry, index)
}

func (h *Handle) preparePendingLocked(limit int, force bool) []*pendingChunk {
	f := h.fs
	chunkSize := int64(f.splitter.Size)
	jobs := make([]*pendingChunk, 0)
	for index, pending := range h.pending {
		if !force && index >= limit {
			continue
		}
		start := int64(index) * chunkSize
		rawSize := h.entry.Size - start
		if rawSize > chunkSize {
			rawSize = chunkSize
		}
		if rawSize <= 0 {
			continue
		}
		if !force && rawSize < chunkSize {
			continue
		}
		pending.rawSize = rawSize
		pending.done = make(chan struct{})
		delete(h.pending, index)
		h.active[index] = pending
		h.jobs[pending] = struct{}{}
		jobs = append(jobs, pending)
	}
	return jobs
}

func (f *FileSystem) submitJobs(h *Handle, jobs []*pendingChunk) {
	for _, item := range jobs {
		job := item
		path := ""
		inode := uint64(0)
		if h != nil {
			path = h.name
			inode = h.inode
		}
		if f.diag != nil {
			f.diag.queueSubmittedJobs.Add(1)
			f.diag.queuePendingJobs.Add(1)
			f.diag.queuePendingBytes.Add(job.rawSize)
		}
		err := f.pool.Submit(func(ctx context.Context) error {
			// 保护去重探测至元数据提交的完整区间，包括被后续写取代的任务。
			if g := f.reclaim; g != nil {
				defer g.leave(g.enter())
			}
			chunkStarted := time.Now()
			ref, runErr := f.putLocalChunk(ctx, job.raw[:job.rawSize])
			chunkErr := runErr
			chunkDuration := time.Since(chunkStarted)
			if f.diag != nil {
				f.diag.chunkPutOperations.Add(1)
				f.diag.chunkPutBytes.Add(job.rawSize)
				f.diag.chunkPutNanos.Add(chunkDuration.Nanoseconds())
			}
			var release bool
			if runErr == nil {
				// Persisting metadata can involve an append-only log or a remote
				// engine. Serialize commits per handle, but keep h.mu out of the
				// I/O path so FUSE writes can continue filling other chunks.
				h.metaMu.Lock()
				h.mu.Lock()
				if h.active[job.index] == job {
					// Only this job's slot changes. The namespace owns the current
					// manifest and attributes; copying and diffing the full manifest
					// here makes each small update grow with the entire file.
					update := meta.FileChunkUpdate{
						Size: h.entry.Size, ModTime: h.entry.ModTime, WriteStamp: h.writeStamp,
						// A failed multi-chunk write may leave a partial raw
						// buffer without an accepted foreground timestamp. Merely
						// publishing that buffer must not create a new ctime.
						PreserveTimes: h.writeStamp == (meta.WriteStamp{}),
						Count:         len(h.entry.Chunks), Index: job.index, Ref: ref,
					}
					h.mu.Unlock()
					if old, updateErr := f.namespace.UpdateFileChunk(ctx, h.inode, update); updateErr != nil {
						runErr = updateErr
					} else {
						// 旧块只作为提示，其他 inode、无名打开文件和在途写仍可能持有该块。
						f.reclaim.retire(old)
						h.mu.Lock()
						// A newer write may have replaced this job while namespace I/O ran
						// without h.mu. The active-map identity is the final publication
						// gate: never let an older job erase its replacement.
						if h.active[job.index] == job {
							if len(h.entry.Chunks) <= job.index {
								h.entry.Chunks = append(h.entry.Chunks, make([]chunk.Ref, job.index+1-len(h.entry.Chunks))...)
							}
							h.entry.Chunks[job.index] = ref
							delete(h.active, job.index)
							h.rememberAppend(job, ref)
							release = job.mapped
						}
						h.mu.Unlock()
					}
				} else {
					h.mu.Unlock()
					// 后端已经写完，槽位却被更新的任务接管。这个引用没有进入
					// 元数据，后续替换不会交回它。只送出提示，由后台复查共享与复用。
					if f.reclaim != nil {
						f.reclaim.retire([]chunk.Ref{ref})
					}
				}
				h.metaMu.Unlock()
			}
			h.mu.Lock()
			job.ref = ref
			job.err = runErr
			// A replacement copied the raw bytes into its own buffer. Once this
			// job is no longer active, it alone owns the old mapping until here.
			if h.active[job.index] != job {
				release = job.mapped
			}
			if runErr != nil {
				f.reconcileQuota()
			}
			if runErr != nil && h.firstErr == nil {
				h.firstErr = runErr
			}
			delete(h.jobs, job)
			h.mu.Unlock()
			h.forgetIfIdle()
			if release {
				releaseRawChunk(job.raw, true)
			}
			if f.diag != nil {
				f.diag.queuePendingJobs.Add(-1)
				f.diag.queuePendingBytes.Add(-job.rawSize)
				f.diag.queueCompletedJobs.Add(1)
				if runErr != nil {
					f.diag.queueErrors.Add(1)
					if chunkErr != nil {
						f.diag.chunkPutErrors.Add(1)
					}
					kind := "chunk"
					if chunkErr == nil {
						kind = "metadata"
					}
					f.diag.error(LogEntry{Kind: kind, Operation: "put", Path: path, Inode: inode, Bytes: job.rawSize, DurationNanos: chunkDuration.Nanoseconds()}, runErr)
				} else {
					f.diag.addLog(LogEntry{Time: time.Now().UTC(), Kind: "chunk", Operation: "put", Path: path, Inode: inode, Bytes: job.rawSize, DurationNanos: chunkDuration.Nanoseconds()})
				}
			}
			// A completed job is also the visibility point for its diagnostics.
			// Publish the done signal last so Fsync/tests observing job.done cannot
			// race the final counters and log entry.
			close(job.done)
			return nil
		})
		if err != nil {
			if f.diag != nil {
				f.diag.queuePendingJobs.Add(-1)
				f.diag.queuePendingBytes.Add(-job.rawSize)
				f.diag.queueErrors.Add(1)
				f.diag.error(LogEntry{Kind: "queue", Operation: "submit", Path: path, Inode: inode, Bytes: job.rawSize}, err)
			}
			f.reconcileQuota()
			h.mu.Lock()
			job.err = err
			if h.firstErr == nil {
				h.firstErr = err
			}
			delete(h.jobs, job)
			h.mu.Unlock()
			close(job.done)
		}
	}
}

func (h *Handle) readChunk(ctx context.Context, entry meta.Entry, index int) ([]byte, error) {
	if pending := h.pending[index]; pending != nil {
		return pending.raw, nil
	}
	if active := h.active[index]; active != nil {
		return active.raw, nil
	}
	return h.fs.readChunk(ctx, entry, index)
}

func (h *Handle) flush(ctx context.Context) error {
	if h.fs.staging != nil {
		return h.flushStaged(ctx, true, true)
	}
	h.flushMu.Lock()
	defer h.flushMu.Unlock()
	h.mu.Lock()
	if h.firstErr != nil {
		err := h.firstErr
		h.mu.Unlock()
		return err
	}
	if !h.entryLoaded {
		h.mu.Unlock()
		return nil
	}
	jobs := h.preparePendingLocked(math.MaxInt, true)
	h.mu.Unlock()
	h.fs.submitJobs(h, jobs)

	h.mu.Lock()
	waitJobs := make([]*pendingChunk, 0, len(h.jobs))
	for job := range h.jobs {
		waitJobs = append(waitJobs, job)
	}
	h.mu.Unlock()
	for _, job := range waitJobs {
		select {
		case <-job.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.firstErr
}

// schedulePending hands all dirty chunks to the worker pool but deliberately
// does not wait for compression or backend persistence. It is used by FUSE
// Release: close(2) is a lifecycle boundary, while Fsync and FileSystem.Close
// remain the explicit completion/durability boundaries.
func (h *Handle) schedulePending(ctx context.Context) error {
	if h.fs.staging != nil {
		return h.flushStaged(ctx, false, false)
	}
	h.flushMu.Lock()
	defer h.flushMu.Unlock()
	h.mu.Lock()
	if h.firstErr != nil {
		err := h.firstErr
		h.mu.Unlock()
		return err
	}
	if !h.entryLoaded {
		h.mu.Unlock()
		return nil
	}
	jobs := h.preparePendingLocked(math.MaxInt, true)
	h.mu.Unlock()
	h.fs.submitJobs(h, jobs)
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.firstErr
}
