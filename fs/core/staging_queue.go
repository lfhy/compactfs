package core

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type stagedTask struct {
	inode   uint64
	index   int
	ref     chunk.Ref
	key     string
	retryAt time.Time
	attempt int
}

// This queue holds references to durable files, never raw buffers. Its length
// is bounded by dirty disk capacity rather than the legacy RAM queue setting.
type stagedQueue struct {
	fs      *FileSystem
	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	tasks   map[string]*stagedTask
	ready   list.List
	changed chan struct{}
	wg      sync.WaitGroup
}

const (
	compactionRawYield    = 2 * time.Millisecond
	compactionQuietPeriod = 100 * time.Millisecond
)

// compactionDelay returns a bounded local scheduling delay. Active foreground
// writes and raw work get a short yield on every poll; after the latest raw
// foreground activity/job completes, the quiet window keeps background
// replacement off the same NVMe array during a burst. UnderPressure is an
// explicit escape hatch so pinned raw chunks can still be retired. This
// function never participates in namespace, placement, CAS, Sync, fsync or
// acknowledgement decisions.
func compactionDelay(rawPending int64, rawLastActivity int64, foregroundWrites int64, stagingEnabled, underPressure bool, now time.Time) time.Duration {
	if !stagingEnabled || underPressure {
		return 0
	}
	if foregroundWrites > 0 {
		return compactionRawYield
	}
	if rawPending > 0 {
		return compactionRawYield
	}
	if rawLastActivity <= 0 {
		return 0
	}
	quietUntil := time.Unix(0, rawLastActivity).Add(compactionQuietPeriod)
	if delay := quietUntil.Sub(now); delay > 0 {
		return delay
	}
	return 0
}

// shouldYieldCompaction keeps foreground raw persistence ahead of background
// encoding while there is still raw work in flight. The staged queue also
// passes active foreground writes directly to compactionDelay. Once the
// durable raw cache reports a waiter, compacting must proceed so it can retire
// pins and relieve capacity; that escape hatch prevents a priority
// inversion/deadlock.
// The inputs are snapshots used only for local scheduling and never decide a
// namespace or placement outcome.
func shouldYieldCompaction(rawPending int64, stagingEnabled, underPressure bool) bool {
	return compactionDelay(rawPending, 0, 0, stagingEnabled, underPressure, time.Now()) > 0
}

func newStagedQueue(f *FileSystem, workers int) *stagedQueue {
	ctx, cancel := context.WithCancel(context.Background())
	q := &stagedQueue{fs: f, ctx: ctx, cancel: cancel, tasks: make(map[string]*stagedTask), changed: make(chan struct{})}
	q.wg.Add(workers + 1)
	for i := 0; i < workers; i++ {
		go q.loop()
	}
	go q.maintain()
	return q
}

func (q *stagedQueue) submit(inode uint64, index int, ref chunk.Ref) {
	key := fmt.Sprintf("%d/%d/%s", inode, index, ref.Hash)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.tasks[key] != nil {
		return
	}
	task := &stagedTask{inode: inode, index: index, ref: ref, key: key}
	q.tasks[key] = task
	q.ready.PushBack(task)
	q.fs.diag.queueSubmittedJobs.Add(1)
	q.fs.diag.queuePendingJobs.Add(1)
	q.fs.diag.queuePendingBytes.Add(ref.RawSize)
	q.signalLocked()
}

func (q *stagedQueue) signalLocked() { close(q.changed); q.changed = make(chan struct{}) }

func (q *stagedQueue) loop() {
	defer q.wg.Done()
	for q.ctx.Err() == nil {
		underPressure := q.fs.staging != nil && q.fs.staging.UnderPressure()
		delay := compactionDelay(q.fs.rawPendingJobs.Load(), q.fs.rawLastActivity.Load(), q.fs.foregroundWrites.Load(), q.fs.staging != nil, underPressure, time.Now())
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-q.ctx.Done():
			}
			timer.Stop()
			continue
		}
		q.mu.Lock()
		var task *stagedTask
		wait := time.Second
		for element := q.ready.Front(); element != nil; element = element.Next() {
			candidate := element.Value.(*stagedTask)
			remaining := time.Until(candidate.retryAt)
			if remaining <= 0 {
				task = candidate
				q.ready.Remove(element)
				break
			}
			if remaining < wait {
				wait = remaining
			}
		}
		changed := q.changed
		q.mu.Unlock()
		if task == nil {
			timer := time.NewTimer(wait)
			select {
			case <-changed:
			case <-timer.C:
			case <-q.ctx.Done():
			}
			timer.Stop()
			continue
		}
		err := q.fs.uploadStaged(q.ctx, task)
		q.mu.Lock()
		if err == nil {
			delete(q.tasks, task.key)
			q.fs.diag.queuePendingJobs.Add(-1)
			q.fs.diag.queuePendingBytes.Add(-task.ref.RawSize)
			q.fs.diag.queueCompletedJobs.Add(1)
		} else if q.ctx.Err() == nil {
			task.attempt++
			shift := task.attempt
			if shift > 6 {
				shift = 6
			}
			task.retryAt = time.Now().Add(time.Duration(1<<shift) * 100 * time.Millisecond)
			q.ready.PushBack(task)
			q.fs.diag.queueErrors.Add(1)
			q.fs.diag.error(LogEntry{Kind: "writeback", Operation: "retry", Inode: task.inode, Bytes: task.ref.RawSize}, err)
		}
		q.signalLocked()
		q.mu.Unlock()
	}
}

func (q *stagedQueue) wait(ctx context.Context, inode uint64) error {
	for {
		q.mu.Lock()
		pending := false
		for _, task := range q.tasks {
			if inode == 0 || task.inode == inode {
				pending = true
				break
			}
		}
		changed := q.changed
		q.mu.Unlock()
		if !pending {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-q.ctx.Done():
			return q.ctx.Err()
		}
	}
}

func (q *stagedQueue) stop() { q.cancel(); q.wg.Wait() }

func (q *stagedQueue) maintain() {
	defer q.wg.Done()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-q.ctx.Done():
			return
		case <-ticker.C:
		}
		q.fs.stagedMu.Lock()
		states := make(map[uint64]*stagedFile, len(q.fs.stagedFiles))
		for inode, state := range q.fs.stagedFiles {
			states[inode] = state
		}
		q.fs.stagedMu.Unlock()
		for inode, state := range states {
			if !state.mu.TryLock() {
				continue
			}
			var jobs []*pendingChunk
			if len(state.pending) > 0 && time.Since(state.lastWrite) >= time.Second {
				var err error
				jobs, err = q.fs.flushStagedLocked(q.ctx, state, inode)
				if err != nil && q.ctx.Err() == nil {
					q.fs.diag.error(LogEntry{Kind: "writeback", Operation: "checkpoint", Inode: inode}, err)
				}
			}
			forget := state.removed && len(state.jobs) == 0
			state.mu.Unlock()
			if forget {
				q.fs.forgetStagedFile(inode, state)
				continue
			}
			if err := q.fs.submitRawStaged(q.ctx, state, inode, jobs); err != nil && q.ctx.Err() == nil {
				q.fs.diag.error(LogEntry{Kind: "raw-cache", Operation: "submit", Inode: inode}, err)
			}
		}
		if err := q.fs.syncStagedMetadata(q.ctx); err != nil && q.ctx.Err() == nil {
			q.fs.diag.error(LogEntry{Kind: "writeback", Operation: "metadata-sync"}, err)
		}
	}
}

func (f *FileSystem) uploadStaged(ctx context.Context, task *stagedTask) error {
	_, current, err := f.namespace.GetChunk(task.inode, task.index)
	if errors.Is(err, meta.ErrNotFound) {
		return f.syncStagedMetadata(ctx)
	}
	if err != nil {
		return err
	}
	if current != task.ref {
		return f.syncStagedMetadata(ctx)
	}
	file, found, err := f.staging.OpenChunk(task.ref.Hash)
	if err != nil {
		return err
	}
	if !found {
		_, latest, lookupErr := f.namespace.GetChunk(task.inode, task.index)
		if errors.Is(lookupErr, meta.ErrNotFound) || (lookupErr == nil && latest != task.ref) {
			return f.syncStagedMetadata(ctx)
		}
		return fmt.Errorf("missing dirty chunk %s", task.ref.Hash)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() != task.ref.RawSize {
		return fmt.Errorf("dirty chunk %s size mismatch: %d != %d", task.ref.Hash, info.Size(), task.ref.RawSize)
	}
	started := time.Now()
	ref, err := f.chunks.PutFileWithHash(ctx, file, task.ref.Hash)
	f.diag.chunkPutOperations.Add(1)
	f.diag.chunkPutBytes.Add(task.ref.RawSize)
	f.diag.chunkPutNanos.Add(time.Since(started).Nanoseconds())
	if err != nil {
		f.diag.chunkPutErrors.Add(1)
		return err
	}
	if ref.Hash != task.ref.Hash {
		return fmt.Errorf("dirty chunk %s checksum mismatch", task.ref.Hash)
	}
	replaced, err := f.namespace.ReplaceChunk(ctx, task.inode, task.index, task.ref, ref)
	if errors.Is(err, meta.ErrNotFound) || (err == nil && !replaced) {
		return f.syncStagedMetadata(ctx)
	}
	if err != nil {
		return err
	}
	// Retain the pin until metadata replacement is durable. Group retirement
	// in maintain/fsync avoids serializing foreground inode updates behind a
	// global metadata fsync for every uploaded chunk. Expedite under pressure.
	f.retireStaged(task.ref)
	if f.staging.UnderPressure() {
		if err := f.syncStagedMetadata(ctx); err != nil {
			return err
		}
	}
	f.diag.addLog(LogEntry{Kind: "writeback", Operation: "uploaded", Inode: task.inode, Bytes: task.ref.RawSize, DurationNanos: time.Since(started).Nanoseconds()})
	return nil
}

func (f *FileSystem) retireStaged(ref chunk.Ref) {
	if ref.Codec != chunk.StagedCodec {
		return
	}
	f.retireMu.Lock()
	f.retired = append(f.retired, ref.Hash)
	f.retireMu.Unlock()
}

func (f *FileSystem) syncStagedMetadata(ctx context.Context) error {
	f.retireMu.Lock()
	defer f.retireMu.Unlock()
	if syncer, ok := f.namespace.Store().Engine.(meta.Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			return err
		}
	}
	for _, key := range f.retired {
		f.staging.Unpin(key)
	}
	f.retired = nil
	return nil
}
