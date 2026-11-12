package core

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
)

// Saturate fileFixture's two raw workers and four queue slots without blocking
// the separate uploader.
func blockRawAdmission(t *testing.T, f *FileSystem) func() {
	t.Helper()
	gate := make(chan struct{})
	entered := make(chan struct{})
	for i := 0; i < 2; i++ {
		if err := f.pool.Submit(func(context.Context) error { entered <- struct{}{}; <-gate; return nil }); err != nil {
			t.Fatal(err)
		}
		<-entered
	}
	for i := 0; i < 4; i++ {
		if err := f.pool.Submit(func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	return func() { close(gate) }
}

func TestCanceledRawAdmissionPreservesRetryableWrite(t *testing.T) {
	f := fileFixture(t, true)
	file, err := f.CreateFile(context.Background(), 1, "cancel-admission", 0)
	if err != nil {
		t.Fatal(err)
	}
	unblock := blockRawAdmission(t, f)
	defer unblock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	want := bytes.Repeat([]byte{0x53}, 1024)
	done := make(chan syscall.Errno, 1)
	go func() { _, status := file.h.Write(ctx, want, 0); done <- status }()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for f.rawPendingJobs.Load() == 0 {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("write did not reach saturated raw queue")
		}
	}
	cancel()
	select {
	case status := <-done:
		if status != syscall.EINTR {
			t.Fatalf("canceled admission: %v", status)
		}
	case <-deadline.C:
		t.Fatal("request cancellation did not release bounded admission")
	}
	state := f.stagedFile(file.Inode())
	state.mu.Lock()
	firstErr, pending, active, jobs := state.firstErr, len(state.pending), len(state.active), len(state.jobs)
	state.mu.Unlock()
	if firstErr != nil || pending != 1 || active != 0 || jobs != 0 {
		t.Fatalf("canceled write is not retryable: err=%v pending=%d active=%d jobs=%d", firstErr, pending, active, jobs)
	}
	if f.stagedBuffers.Load() != 1 || f.stagedMutable.Load() != 1 || f.rawPendingJobs.Load() != 0 || f.rawPendingBytes.Load() != 0 {
		t.Fatal("canceled admission lost buffer ownership/accounting")
	}
	if got := stageRead(t, file.h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("canceled admission lost accepted bytes")
	}
}

func TestRawAdmissionCancellationKeepsNewerState(t *testing.T) {
	for _, change := range []string{"restore", "pending", "active", "truncate", "truncate-tail", "deadline"} {
		t.Run(change, func(t *testing.T) {
			f := fileFixture(t, true)
			ctx := context.Background()
			file, err := f.CreateFile(ctx, 1, "interleaved", 0)
			if err != nil {
				t.Fatal(err)
			}
			state := f.stagedFile(file.Inode())
			want := bytes.Repeat([]byte{0x31}, 1024)
			state.mu.Lock()
			oldJobs, err := f.writeStagedLocked(ctx, state, file.Inode(), want, 0)
			state.mu.Unlock()
			if err != nil || len(oldJobs) != 1 {
				t.Fatalf("seal old write: jobs=%d err=%v", len(oldJobs), err)
			}
			var newJobs []*pendingChunk
			state.mu.Lock()
			switch change {
			case "pending":
				copy(want[311:], "new")
				newJobs, err = f.writeStagedLocked(ctx, state, file.Inode(), []byte("new"), 311)
			case "active":
				want = bytes.Repeat([]byte{0x72}, 1024)
				newJobs, err = f.writeStagedLocked(ctx, state, file.Inode(), want, 0)
			case "truncate":
				size := int64(0)
				_, newJobs, err = f.setAttrStagedLocked(ctx, state, file.Inode(), AttrUpdate{Size: &size})
				want = nil
			case "truncate-tail":
				size := int64(633)
				_, newJobs, err = f.setAttrStagedLocked(ctx, state, file.Inode(), AttrUpdate{Size: &size})
				clear(want[size:])
			}
			state.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if change == "deadline" {
				var stop context.CancelFunc
				cancelled, stop = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer stop()
			}
			if err := f.submitRawStaged(cancelled, state, file.Inode(), oldJobs); !errors.Is(err, cancelled.Err()) {
				t.Fatalf("admission cancellation: %v", err)
			}
			select {
			case <-oldJobs[0].done:
			default:
				t.Fatal("unsubmitted job completion was not published")
			}
			state.mu.Lock()
			if state.pending[0] == oldJobs[0] {
				t.Error("completed job reused as mutable state")
			}
			firstErr := state.firstErr
			state.mu.Unlock()
			if firstErr != nil {
				t.Fatalf("request cancellation became sticky: %v", firstErr)
			}
			if err := f.submitRawStaged(ctx, state, file.Inode(), newJobs); err != nil {
				t.Fatal(err)
			}
			if change == "truncate" || change == "truncate-tail" {
				if err := file.Truncate(ctx, 1024); err != nil {
					t.Fatal(err)
				}
				if change == "truncate" {
					want = make([]byte, 1024)
				}
			}
			if _, err := file.WriteAt(ctx, []byte("later"), 917); err != nil {
				t.Fatalf("healthy write after canceled admission: %v", err)
			}
			copy(want[917:], "later")
			if err := file.Sync(ctx, true); err != nil {
				t.Fatalf("retry sync: %v", err)
			}
			if got := stageRead(t, file.h, len(want), 0); !bytes.Equal(got, want) {
				t.Fatal("retry/newer write content differs")
			}
			if f.stagedBuffers.Load() != 0 || f.stagedMutable.Load() != 0 || f.rawPendingJobs.Load() != 0 || f.rawPendingBytes.Load() != 0 {
				t.Fatal("raw ownership counters did not drain")
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSyncRawAdmissionTimeoutRetainsTail(t *testing.T) {
	f := fileFixture(t, true)
	ctx := context.Background()
	file, err := f.CreateFile(ctx, 1, "sync-timeout", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("tail"), 83)
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	unblock := blockRawAdmission(t, f)
	// Release before the fixture's cleanup, including on a failed assertion.
	var once sync.Once
	release := func() { once.Do(unblock) }
	defer release()
	bounded, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	if err := file.Sync(bounded, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("saturated sync did not honor deadline: %v", err)
	}
	release()
	if err := file.Truncate(ctx, 1024); err != nil {
		t.Fatalf("grow restored tail: %v", err)
	}
	want = append(want, make([]byte, 1024-len(want))...)
	if err := file.Sync(ctx, true); err != nil {
		t.Fatalf("retry sync: %v", err)
	}
	if got := stageRead(t, file.h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("restored short tail lost bytes or exposed uninitialized extension")
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRawWorkerCancellationRetainsFailureAndBuffer(t *testing.T) {
	x := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 32<<10)
	gate, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	defer func() {
		release()
		if err := x.f.Close(); !errors.Is(err, context.Canceled) {
			t.Errorf("close failed raw worker: %v", err)
		}
		if x.f.stagedBuffers.Load() != 0 || x.f.stagedMutable.Load() != 0 {
			t.Error("close retained failed raw buffer")
		}
		if err := x.raw.Close(); err != nil {
			t.Error(err)
		}
		if err := x.engine.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := x.f.pool.Submit(func(context.Context) error { close(entered); <-gate; return context.Canceled }); err != nil {
		t.Fatal(err)
	}
	<-entered
	h := stageHandle(t, x, "worker-cancel")
	if _, status := h.Write(context.Background(), bytes.Repeat([]byte{0x64}, 1024), 0); status != 0 {
		t.Fatal(status)
	}
	release() // The queued raw job executes with the pool's canceled context.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	state := x.f.stagedFile(h.inode)
	if err := x.f.waitRawStaged(ctx, state); !errors.Is(err, context.Canceled) {
		t.Fatalf("worker cancellation was hidden: %v", err)
	}
	state.mu.Lock()
	active, pending := len(state.active), len(state.pending)
	state.mu.Unlock()
	if active != 1 || pending != 0 || x.f.stagedBuffers.Load() != 1 || x.f.rawPendingJobs.Load() != 0 {
		t.Fatal("failed admitted job lost its raw buffer or completion accounting")
	}
	if _, status := h.Write(context.Background(), []byte("retry"), 0); status != syscall.EIO {
		t.Fatalf("healthy request after worker cancellation: %v", status)
	}
}

type observedRawWaitContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *observedRawWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func TestRawAdmissionCancellationFailsExistingSyncWaiter(t *testing.T) {
	root := t.TempDir()
	objects := backend.NewMemory()
	x := openStageFixture(t, root, codec.Raw{}, objects, 32<<10)
	defer func() { x.close(t) }()
	h := stageHandle(t, x, "sync-waiter")
	state := x.f.stagedFile(h.inode)
	want := bytes.Repeat([]byte{0x27}, 1024)
	state.mu.Lock()
	jobs, err := x.f.writeStagedLocked(context.Background(), state, h.inode, want, 0)
	state.mu.Unlock()
	if err != nil || len(jobs) != 1 {
		t.Fatalf("seal write: jobs=%d err=%v", len(jobs), err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	waitCtx := &observedRawWaitContext{Context: ctx, entered: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- x.f.waitRawStaged(waitCtx, state) }()
	// waitRawStaged evaluates Done only after snapshotting jobs and while
	// selecting on this old job. The cancellation cannot overtake its snapshot.
	select {
	case <-waitCtx.entered:
	case <-ctx.Done():
		t.Fatal("sync waiter did not snapshot raw job")
	}
	request, stop := context.WithCancel(context.Background())
	stop()
	if err := x.f.submitRawStaged(request, state, h.inode, jobs); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission: %v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("sync waiter falsely confirmed unpersisted raw: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("canceled job did not complete sync waiter")
	}
	if err := x.f.Sync(ctx); err != nil {
		t.Fatalf("new sync could not retry canceled admission: %v", err)
	}
	inode := h.inode
	x.close(t)
	x = openStageFixture(t, root, codec.Raw{}, objects, 32<<10)
	h = &Handle{fs: x.f, inode: inode, name: "sync-waiter"}
	if got := stageRead(t, h, len(want), 0); !bytes.Equal(got, want) {
		t.Fatal("retry sync did not survive closing and reopening metadata/raw store")
	}
}

func TestHealthyHandleDoesNotRetryInternalCancellation(t *testing.T) {
	for _, staged := range []bool{false, true} {
		f := fileFixture(t, staged)
		ctx := context.Background()
		file, err := f.CreateFile(ctx, 1, "sticky-cancel", 0)
		if err != nil {
			t.Fatal(err)
		}
		setErr := func(err error) {
			if staged {
				state := f.stagedFile(file.Inode())
				state.mu.Lock()
				state.firstErr = err
				state.mu.Unlock()
			} else {
				file.h.mu.Lock()
				file.h.firstErr = err
				file.h.mu.Unlock()
			}
		}
		setErr(context.Canceled)
		if _, status := file.h.Write(ctx, []byte("x"), 0); status != syscall.EIO {
			t.Errorf("healthy write maps internal cancellation to %v", status)
		}
		if status := file.h.Flush(ctx); status != syscall.EIO {
			t.Errorf("healthy flush maps internal cancellation to %v", status)
		}
		if status := file.h.Fsync(ctx); status != syscall.EIO {
			t.Errorf("healthy fsync maps internal cancellation to %v", status)
		}
		if status := file.h.Release(ctx); status != syscall.EIO {
			t.Errorf("healthy release maps internal cancellation to %v", status)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, status := file.h.Write(cancelled, []byte("x"), 0); status != syscall.EINTR {
			t.Errorf("canceled request maps cancellation to %v", status)
		}
		setErr(nil)
		if err := file.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
