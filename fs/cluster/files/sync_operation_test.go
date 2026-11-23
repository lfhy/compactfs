package files

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestFilesystemSyncReleasesStateAndBlocksNewMutations(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx := context.Background()
	first, err := writer.CreateData(ctx, 1, "sync-blocked", 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := writer.CreateData(ctx, 1, "sync-independent", 0)
	if err != nil {
		t.Fatal(err)
	}

	blocked := &blockingSyncFile{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	fixture.server.mu.Lock()
	shared := fixture.server.files[first.Inode()]
	blocked.DataFile = shared.file
	shared.file = blocked
	fixture.server.mu.Unlock()
	var release sync.Once
	unblock := func() { release.Do(func() { close(blocked.release) }) }
	defer unblock()

	syncDone := make(chan error, 1)
	go func() { syncDone <- writer.Sync(ctx) }()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("filesystem sync did not enter the blocked core call")
	}

	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := second.Stat(probeCtx); err != nil {
		t.Fatalf("read serialized behind filesystem sync: %v", err)
	}
	if _, err := writer.CreateData(probeCtx, 1, "sync-new-file", 0); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("mutation during filesystem sync = %v, want EBUSY", err)
	}

	unblock()
	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatalf("filesystem sync: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("filesystem sync did not finish after release")
	}
	if _, err := writer.CreateData(probeCtx, 1, "sync-after", 0); err != nil {
		t.Fatalf("mutation after filesystem sync: %v", err)
	}
}

func TestFilesystemSyncRejectedDuringQuiesce(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	if _, err := writer.CreateData(context.Background(), 1, "sync-during-quiesce", 0); err != nil {
		t.Fatal(err)
	}

	captureEntered := make(chan struct{})
	releaseCapture := make(chan struct{})
	quiesceDone := make(chan error, 1)
	go func() {
		quiesceDone <- fixture.server.Quiesce(context.Background(), func() error {
			close(captureEntered)
			<-releaseCapture
			return nil
		})
	}()
	select {
	case <-captureEntered:
	case <-time.After(5 * time.Second):
		close(releaseCapture)
		t.Fatal("quiesce did not reach capture")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if err := writer.Sync(probeCtx); !errors.Is(err, syscall.EBUSY) {
		close(releaseCapture)
		t.Fatalf("filesystem sync during quiesce = %v, want EBUSY", err)
	}
	close(releaseCapture)
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not finish")
	}
}

func TestCanceledFilesystemSyncReleasesBarrier(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	file, err := writer.CreateData(context.Background(), 1, "sync-canceled", 0)
	if err != nil {
		t.Fatal(err)
	}
	blocked := &blockingSyncFile{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	fixture.server.mu.Lock()
	shared := fixture.server.files[file.Inode()]
	blocked.DataFile = shared.file
	shared.file = blocked
	fixture.server.mu.Unlock()

	syncCtx, cancelSync := context.WithCancel(context.Background())
	syncDone := make(chan error, 1)
	go func() { syncDone <- writer.Sync(syncCtx) }()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		cancelSync()
		t.Fatal("filesystem sync did not enter the blocked core call")
	}
	cancelSync()
	select {
	case err := <-syncDone:
		if err == nil {
			t.Fatal("canceled filesystem sync returned success")
		}
	case <-time.After(5 * time.Second):
		close(blocked.release)
		t.Fatal("canceled filesystem sync did not return")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	for {
		if _, err := writer.CreateData(probeCtx, 1, "sync-after-cancel", 0); err == nil {
			break
		} else if !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("mutation after canceled filesystem sync: %v", err)
		}
		select {
		case <-probeCtx.Done():
			t.Fatalf("canceled filesystem sync retained its barrier: %v", probeCtx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}
