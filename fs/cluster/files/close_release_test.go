package files

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

type closeReleaseTrackedFile struct {
	core.DataFile
	externalFile
	calls atomic.Int32
}

func (f *closeReleaseTrackedFile) CloseLocal(ctx context.Context) error {
	f.calls.Add(1)
	return f.DataFile.CloseLocal(ctx)
}

type blockedCloseReleaseLeases struct {
	*testWriterLeases
	started chan struct{}
	unblock chan struct{}
	start   sync.Once
	release sync.Once
}

func (l *blockedCloseReleaseLeases) Release(ctx context.Context, id string, epoch uint64) error {
	l.start.Do(func() { close(l.started) })
	select {
	case <-l.unblock:
		return l.testWriterLeases.Release(ctx, id, epoch)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *blockedCloseReleaseLeases) resume() { l.release.Do(func() { close(l.unblock) }) }

func TestServerCloseDeadlineWhileRealDirectCleanupIsBlocked(t *testing.T) {
	for _, trigger := range []string{"direct-abort", "failed-begin-after-acquire"} {
		t.Run(trigger, func(t *testing.T) {
			f := newDirectFixture(t, false, "raw")
			ctx := context.Background()
			file, err := f.client.CreateData(ctx, 1, "release-close", 0600)
			if err != nil {
				t.Fatal(err)
			}
			leases := &blockedCloseReleaseLeases{testWriterLeases: newTestWriterLeases(), started: make(chan struct{}), unblock: make(chan struct{})}
			defer leases.resume()
			f.server.mu.Lock()
			f.server.cfg.Leases = leases
			shared := f.server.files[file.Inode()]
			tracked := &closeReleaseTrackedFile{DataFile: shared.file, externalFile: shared.file.(externalFile)}
			shared.file = tracked
			f.server.mu.Unlock()
			remote := file.(*File)
			if trigger == "direct-abort" {
				begin, err := remote.call(ctx, "direct.begin", request{Size: 1})
				if err != nil || begin.Direct == nil {
					t.Fatalf("direct.begin: plan=%v error=%v", begin.Direct != nil, err)
				}
				if _, err := remote.call(ctx, "direct.abort", request{Lease: begin.Direct.ID}); err != nil {
					t.Fatal(err)
				}
			} else if _, err := remote.call(ctx, "direct.begin", request{Size: 1, GrantFormat: 999}); !errors.Is(err, syscall.EPROTONOSUPPORT) {
				t.Fatalf("failed direct.begin did not reach the post-acquire failure: %v", err)
			}
			select {
			case <-leases.started:
			case <-time.After(time.Second):
				t.Fatal("real direct cleanup did not reach durable Release")
			}
			leases.mu.Lock()
			remaining := len(leases.records)
			leases.mu.Unlock()
			if remaining != 1 {
				t.Fatalf("cleanup must still own one durable lease, got %d", remaining)
			}
			f.server.mu.Lock()
			wantHandles, wantSessions := len(f.server.handles), len(f.server.sessions)
			f.server.mu.Unlock()

			// Run two concurrent Close calls and another retry while Release is
			// still blocked. Every call must honor its deadline and retain one
			// shared waiter, with no waiter owning storage cleanup.
			var releaseDone chan struct{}
			for attempt := 0; attempt < 2; attempt++ {
				finished := make(chan error, 2)
				for i := 0; i < 2; i++ {
					go func() {
						closeCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
						defer cancel()
						finished <- f.server.Close(closeCtx)
					}()
				}
				for i := 0; i < 2; i++ {
					select {
					case err := <-finished:
						if !errors.Is(err, context.DeadlineExceeded) {
							t.Fatalf("Close waiting for release: %v", err)
						}
					case <-time.After(time.Second):
						t.Fatal("Close ignored its deadline while durable Release was blocked")
					}
				}
				if !f.server.mu.TryLock() {
					t.Fatal("Close retained the state lock while waiting for durable Release")
				}
				retained := f.server.closed && f.server.files[file.Inode()] == shared && len(f.server.handles) == wantHandles && len(f.server.sessions) == wantSessions
				currentDone := f.server.releaseDone
				f.server.mu.Unlock()
				if !retained || tracked.calls.Load() != 0 {
					t.Fatalf("deadline discarded ownership or closed storage: retained=%t close calls=%d", retained, tracked.calls.Load())
				}
				if currentDone == nil || releaseDone != nil && releaseDone != currentDone {
					t.Fatal("Close did not reuse its single cleanup waiter")
				}
				releaseDone = currentDone
			}

			leases.resume()
			select {
			case <-releaseDone:
			case <-time.After(time.Second):
				t.Fatal("cleanup waiter did not join completed Release")
			}
			if tracked.calls.Load() != 0 {
				t.Fatal("abandoned Close waiter closed storage after its caller returned")
			}
			leases.mu.Lock()
			remaining, released := len(leases.records), leases.releases
			leases.mu.Unlock()
			if remaining != 0 || released != 1 {
				t.Fatalf("durable cleanup was lost or repeated: remaining=%d releases=%d", remaining, released)
			}
			finished := make(chan error, 2)
			for i := 0; i < 2; i++ {
				go func() { finished <- f.server.Close(ctx) }()
			}
			for i := 0; i < 2; i++ {
				select {
				case err := <-finished:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("Close retry did not finish after Release completed")
				}
			}
			if tracked.calls.Load() != 1 {
				t.Fatalf("concurrent Close retried storage close: calls=%d", tracked.calls.Load())
			}
			if err := f.server.Close(ctx); err != nil || tracked.calls.Load() != 1 {
				t.Fatalf("repeated successful Close: calls=%d error=%v", tracked.calls.Load(), err)
			}
		})
	}
}
