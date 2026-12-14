package core

import (
	"context"
	"errors"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func (f *FileSystem) rawForStagedWrite(ctx context.Context, state *stagedFile, inode uint64, index int) (*pendingChunk, error) {
	raw, mapped, initialized, err := f.rawBuffers.get()
	if err != nil {
		return nil, err
	}
	pending := &pendingChunk{index: index, raw: raw, mapped: mapped, initialized: initialized}
	if active := state.active[index]; active != nil {
		copy(raw, active.raw[:active.rawSize])
		pending.initialized = int(active.rawSize)
		return pending, nil
	}
	_, ref, err := f.namespace.GetChunk(inode, index)
	if err != nil {
		f.rawBuffers.put(raw, mapped)
		return nil, err
	}
	if ref.Hash != "" {
		// The manifest remains unchanged until this pending chunk is sealed.
		// Background replacement of a staged ref preserves its hash, and
		// readRef resolves that transition if the original raw inode is gone.
		pending.baseRef, pending.baseInode = ref, inode
		pending.initialized = 0
	}
	return pending, nil
}

// prepareStaged loads old bytes only when the requested prefix contains an
// unwritten range. Full coverage can be assembled across out-of-order FUSE
// requests without reading or decompressing the overwritten backend object.
// An active raw job is copied eagerly in rawForStagedWrite because its RAM may
// be recycled after the inode lock is released.
func (f *FileSystem) prepareStaged(ctx context.Context, p *pendingChunk, limit int) error {
	if p.baseRef.Hash != "" {
		baseLimit := int(p.baseRef.RawSize)
		if baseLimit > limit {
			baseLimit = limit
		}
		cursor := p.initialized
		missing := false
		for _, span := range p.coverage {
			if cursor >= baseLimit {
				break
			}
			if span.Start > cursor {
				missing = true
				break
			}
			if span.End > cursor {
				cursor = span.End
			}
		}
		missing = missing || cursor < baseLimit
		if missing {
			previous, err := f.readRef(ctx, p.baseInode, p.index, p.baseRef)
			if err != nil {
				return err
			}
			if int64(len(previous)) != p.baseRef.RawSize || len(previous) > len(p.raw) {
				return errors.New("old raw chunk size mismatch")
			}
			cursor = p.initialized
			for _, span := range p.coverage {
				if cursor >= len(previous) {
					break
				}
				end := span.Start
				if end > len(previous) {
					end = len(previous)
				}
				if end > cursor {
					copy(p.raw[cursor:end], previous[cursor:end])
				}
				if span.End > cursor {
					cursor = span.End
				}
			}
			if cursor < len(previous) {
				copy(p.raw[cursor:len(previous)], previous[cursor:])
			}
			p.initialized = len(previous)
			p.baseRef = chunk.Ref{}
		} else if int64(limit) >= p.baseRef.RawSize {
			p.baseRef = chunk.Ref{}
		}
	}
	f.initializeStaged(p, limit)
	return nil
}

// initializeStaged clears only gaps in the requested prefix. Fully overwritten
// chunks never scan dirty memory just to zero bytes the caller will replace.
// The inode lock protects both coverage and initialization while mutable.
func (f *FileSystem) initializeStaged(p *pendingChunk, limit int) {
	if p.initialized >= limit {
		return
	}
	cursor, cleared := p.initialized, 0
	for _, span := range p.coverage {
		if span.End <= cursor {
			continue
		}
		end := span.Start
		if end > limit {
			end = limit
		}
		if end > cursor {
			clear(p.raw[cursor:end])
			cleared += end - cursor
		}
		if span.End > cursor {
			cursor = span.End
		}
		if cursor >= limit {
			break
		}
	}
	if cursor < limit {
		clear(p.raw[cursor:limit])
		cleared += limit - cursor
	}
	p.initialized = limit
	f.rawBuffers.zeroedBytes.Add(int64(cleared))
}

// The bounded RAM pool persists raw chunks only. Encoder backlog lives on
// disk, so filling this pool depends on NVMe admission, not gzip throughput.
func (f *FileSystem) submitRawStaged(ctx context.Context, state *stagedFile, inode uint64, jobs []*pendingChunk) error {
	if len(jobs) != 0 {
		f.rawLastActivity.Store(time.Now().UnixNano())
	}
	var firstErr error
	for _, job := range jobs {
		job := job
		f.rawPendingJobs.Add(1)
		f.rawPendingBytes.Add(job.rawSize)
		err := f.pool.SubmitContext(ctx, func(poolCtx context.Context) error {
			state.mu.Lock()
			current := state.active[job.index] == job
			state.mu.Unlock()
			var ref chunk.Ref
			var runErr error
			pinned := false
			if current {
				runErr = poolCtx.Err()
				if runErr == nil {
					raw := job.raw[:job.rawSize]
					key := chunk.Hash(raw)
					runErr = f.staging.PutPin(poolCtx, key, raw)
					if runErr == nil {
						pinned = true
						ref = chunk.Ref{Hash: key, RawSize: job.rawSize, StoredSize: job.rawSize, Codec: chunk.StagedCodec}
					}
				}
			}
			f.finishRawStaged(poolCtx, state, inode, job, ref, pinned, runErr, false)
			return nil
		})
		if err != nil {
			// The pool never took this job. A canceled admission must retain
			// accepted bytes for the next write/flush, without poisoning the inode
			// with a short-lived request's error. Pool/backend failures still stick.
			retry := ctx.Err() != nil && errors.Is(err, ctx.Err())
			f.finishRawStaged(context.Background(), state, inode, job, chunk.Ref{}, false, err, retry)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (f *FileSystem) finishRawStaged(ctx context.Context, state *stagedFile, inode uint64, job *pendingChunk, ref chunk.Ref, pinned bool, runErr error, retry bool) {
	state.mu.Lock()
	admissionErr := runErr
	current := state.active[job.index] == job && int64(job.index)*int64(f.splitter.Size) < state.size
	transferred := false
	if retry && current {
		if state.pending[job.index] == nil {
			// Waiters may still hold job.done, so transfer only buffer ownership
			// to a fresh mutable record. A later pending record already copied
			// this job's initialized prefix and owns all newer writes.
			pending := *job
			pending.done, pending.err, pending.rawSize = nil, nil, 0
			pending.ref = chunk.Ref{}
			state.pending[job.index] = &pending
			f.stagedMutable.Add(1)
			transferred = true
		}
		runErr = nil
	}
	committed := false
	if !current {
		runErr = nil
	} else if runErr == nil && pinned {
		runErr = f.persistStaged(ctx, state, inode, job.index, &ref)
		if errors.Is(runErr, meta.ErrNotFound) {
			runErr = nil
			current = false
		} else if runErr == nil {
			committed = true
		}
	}
	if pinned && !committed {
		f.staging.Unpin(ref.Hash)
	}
	release := runErr == nil || !current
	if release && state.active[job.index] == job {
		delete(state.active, job.index)
	}
	if runErr != nil && state.firstErr == nil {
		state.firstErr = runErr
	}
	if committed {
		f.stagedQueue.submit(inode, job.index, ref)
	}
	job.ref = ref
	job.err = runErr
	if retry {
		// An already waiting fsync must fail this canceled attempt rather than
		// confirm bytes now returned to mutable RAM. A later sync can retry.
		job.err = admissionErr
	}
	if release && !transferred {
		f.rawBuffers.put(job.raw, job.mapped)
		f.stagedBuffers.Add(-1)
	}
	// Start the compaction quiet window after the raw persistence attempt has
	// actually completed. Submission alone is not enough when local fsync is
	// slow; otherwise a long raw job could be followed immediately by an
	// uploader while the foreground burst is still draining.
	f.rawLastActivity.Store(time.Now().UnixNano())
	f.rawPendingJobs.Add(-1)
	f.rawPendingBytes.Add(-job.rawSize)
	if runErr != nil {
		f.rawErrors.Add(1)
		f.diag.error(LogEntry{Kind: "raw-cache", Operation: "persist", Inode: inode, Bytes: job.rawSize, Time: time.Now().UTC()}, runErr)
	}
	delete(state.jobs, job)
	close(job.done)
	forget := state.removed && len(state.jobs) == 0
	state.mu.Unlock()
	if forget {
		f.forgetStagedFile(inode, state)
	}
}

func (f *FileSystem) waitRawStaged(ctx context.Context, state *stagedFile) error {
	state.mu.Lock()
	jobs := make([]*pendingChunk, 0, len(state.jobs))
	for job := range state.jobs {
		jobs = append(jobs, job)
	}
	state.mu.Unlock()
	for _, job := range jobs {
		select {
		case <-job.done:
			if job.err != nil {
				return job.err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.firstErr
}

func (f *FileSystem) waitAllRawStaged(ctx context.Context) error {
	f.stagedMu.Lock()
	states := make([]*stagedFile, 0, len(f.stagedFiles))
	for _, state := range f.stagedFiles {
		states = append(states, state)
	}
	f.stagedMu.Unlock()
	for _, state := range states {
		if err := f.waitRawStaged(ctx, state); err != nil {
			return err
		}
	}
	return nil
}

func (f *FileSystem) releaseStagedMemory() {
	f.stagedMu.Lock()
	defer f.stagedMu.Unlock()
	for _, state := range f.stagedFiles {
		state.mu.Lock()
		for index, job := range state.pending {
			f.rawBuffers.put(job.raw, job.mapped)
			delete(state.pending, index)
			f.stagedBuffers.Add(-1)
			f.stagedMutable.Add(-1)
		}
		for index, job := range state.active {
			f.rawBuffers.put(job.raw, job.mapped)
			delete(state.active, index)
			f.stagedBuffers.Add(-1)
		}
		state.mu.Unlock()
	}
}
