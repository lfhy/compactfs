package core

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// Observe the actual Close waiting for the topology read lock. Together with
// awaitCoreCallBlocked this orders the two public operations without a
// production hook, mutex internals, source-line assumptions, or scheduling sleeps.
func awaitLinkedCloseOrphanReadLock(t *testing.T, ctx context.Context) {
	t.Helper()
	buffer := make([]byte, 1<<20)
	for ctx.Err() == nil {
		n := runtime.Stack(buffer, true)
		for _, stack := range strings.Split(string(buffer[:n]), "\n\n") {
			if strings.Contains(stack, "github.com/lfhy/compactfs/fs/core.(*Handle).closeReference(") &&
				strings.Contains(stack, "sync.(*RWMutex).RLock(") {
				return
			}
		}
		runtime.Gosched()
	}
	t.Fatalf("Close did not reach the topology read lock: %v", ctx.Err())
}

// This is a local inode-owner ordering regression, not distributed fencing.
// Moving IsOrphan before RLock makes Close observe a linked inode while Unlink
// owns the write lock, then retire the last handle without reaping its orphan.
func TestLinkedCloseChecksOrphanInsideTopologyReadLock(t *testing.T) {
	engine := meta.NewMemoryEngine()
	namespace, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Config{
		Namespace: namespace,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 1024, Workers: 1, WriteQueue: 2, Read: &ReadConfig{Workers: 1},
	})
	if err != nil {
		_ = engine.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	var openHeld, orphanHeld bool
	var unlinkJoined, closeJoined chan struct{}
	t.Cleanup(func() {
		// Unlock before cancellation/join, including when a stack assertion
		// calls Fatal. Cancellation alone cannot release Go mutex waiters.
		if openHeld {
			f.openMu.Unlock()
			openHeld = false
		}
		if orphanHeld {
			f.orphanMu.Unlock()
			orphanHeld = false
		}
		cancel()
		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		joined := true
		for _, job := range []struct {
			name string
			done chan struct{}
		}{{"Unlink", unlinkJoined}, {"Close", closeJoined}} {
			if job.done == nil {
				continue
			}
			select {
			case <-job.done:
			case <-deadline.C:
				t.Errorf("owned %s goroutine did not join after unlocking and cancellation", job.name)
				joined = false
			}
			if !joined {
				break
			}
		}
		if !joined {
			// Do not close resources beneath an unjoined operation or turn
			// a bounded failure into an unbounded FileSystem.Close wait.
			return
		}
		if err := f.Close(); err != nil {
			t.Error(err)
		}
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})

	const size = int64(17)
	file, err := f.CreateFile(ctx, 1, "last-link", size)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if f.quota.UsageBytes() != size || f.openHandleCount.Load() != 1 {
		t.Fatal("fixture must own one linked inode and its quota")
	}

	// Unlink must decide retention while refs is still one. Hold the reaper
	// admission separately: after publication Unlink releases topologyMu before
	// requesting background work, so Close can finish while no reaper can run.
	f.orphanMu.Lock()
	orphanHeld = true
	f.openMu.Lock()
	openHeld = true
	unlinkDone := make(chan error, 1)
	unlinkJoined = make(chan struct{})
	go func() {
		defer close(unlinkJoined)
		unlinkDone <- f.Unlink(ctx, 1, "last-link", meta.UnlinkNonDirectory)
	}()
	awaitCoreCallBlocked(t, "mutateDentry", "sync.(*Mutex).Lock")

	closeDone := make(chan error, 1)
	closeJoined = make(chan struct{})
	go func() {
		defer close(closeJoined)
		closeDone <- file.Close(ctx)
	}()
	awaitLinkedCloseOrphanReadLock(t, ctx)

	f.openMu.Unlock()
	openHeld = false
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatalf("Close did not finish after retained Unlink published: %v", ctx.Err())
	}
	// orphanMu is still held. Any successful cleanup here belongs to Close,
	// never the periodic/background reaper repairing an incorrect fast path.
	if f.namespace.IsOrphan(file.Inode()) {
		t.Fatal("Close skipped the orphan published while it waited for topologyMu")
	}
	if _, err := f.namespace.Get(file.Inode()); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("closed orphan inode remains: %v", err)
	}
	if _, err := f.namespace.Lookup(1, "last-link"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("unlinked name remains: %v", err)
	}
	if got := f.quota.UsageBytes(); got != 0 {
		t.Fatalf("closed orphan retained quota: %d", got)
	}
	f.openMu.Lock()
	refs, mapped, count := file.h.refs, f.openHandles[file.Inode()], f.openHandleCount.Load()
	f.openMu.Unlock()
	if refs != 0 || mapped != nil || count != 0 {
		t.Fatalf("closed owner remains: refs=%d mapped=%t count=%d", refs, mapped != nil, count)
	}

	f.orphanMu.Unlock()
	orphanHeld = false
	select {
	case err := <-unlinkDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatalf("Unlink did not finish after reaper admission released: %v", ctx.Err())
	}
}
