package fs

import (
	"context"
	"errors"
	"time"

	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/metadata"
)

func (f *FileSystem) rawForStagedWrite(ctx context.Context, state *stagedFile, inode uint64, index int) ([]byte, bool, error) {
	if active := state.active[index]; active != nil {
		raw, mapped, err := allocateRawChunk(f.splitter.Size)
		if err != nil {
			return nil, false, err
		}
		copy(raw, active.raw)
		return raw, mapped, nil
	}
	_, ref, err := f.namespace.GetChunk(inode, index)
	if err != nil {
		return nil, false, err
	}
	raw, mapped, err := allocateRawChunk(f.splitter.Size)
	if err != nil {
		return nil, false, err
	}
	if ref.Hash != "" {
		previous, err := f.readRef(ctx, inode, index, ref)
		if err != nil {
			releaseRawChunk(raw, mapped)
			return nil, false, err
		}
		copy(raw, previous)
	}
	return raw, mapped, nil
}

// The bounded RAM pool persists raw chunks only. Encoder backlog lives on
// disk, so filling this pool depends on NVMe admission, not gzip throughput.
func (f *FileSystem) submitRawStaged(ctx context.Context, state *stagedFile, inode uint64, jobs []*pendingChunk) error {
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
					key := f.chunks.Hasher(raw)
					runErr = f.staging.PutPin(poolCtx, key, raw)
					if runErr == nil {
						pinned = true
						ref = chunk.Ref{Hash: key, RawSize: job.rawSize, StoredSize: job.rawSize, Codec: chunk.StagedCodec}
					}
				}
			}
			f.finishRawStaged(poolCtx, state, inode, job, ref, pinned, runErr)
			return nil
		})
		if err != nil {
			f.finishRawStaged(context.Background(), state, inode, job, chunk.Ref{}, false, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (f *FileSystem) finishRawStaged(ctx context.Context, state *stagedFile, inode uint64, job *pendingChunk, ref chunk.Ref, pinned bool, runErr error) {
	state.mu.Lock()
	current := state.active[job.index] == job && int64(job.index)*int64(f.splitter.Size) < state.size
	committed := false
	if !current {
		runErr = nil
	} else if runErr == nil && pinned {
		runErr = f.persistStaged(ctx, state, inode, job.index, &ref)
		if errors.Is(runErr, metadata.ErrNotFound) {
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
	if release {
		releaseRawChunk(job.raw, job.mapped)
		f.stagedBuffers.Add(-1)
	}
	f.rawPendingJobs.Add(-1)
	f.rawPendingBytes.Add(-job.rawSize)
	if runErr != nil {
		f.rawErrors.Add(1)
		f.diag.error(LogEntry{Kind: "raw-cache", Operation: "persist", Inode: inode, Bytes: job.rawSize, Time: time.Now().UTC()}, runErr)
	}
	delete(state.jobs, job)
	close(job.done)
	state.mu.Unlock()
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
			releaseRawChunk(job.raw, job.mapped)
			delete(state.pending, index)
			f.stagedBuffers.Add(-1)
			f.stagedMutable.Add(-1)
		}
		for index, job := range state.active {
			releaseRawChunk(job.raw, job.mapped)
			delete(state.active, index)
			f.stagedBuffers.Add(-1)
		}
		state.mu.Unlock()
	}
}
