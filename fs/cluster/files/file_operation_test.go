package files

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

type blockingSyncFile struct {
	core.DataFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *blockingSyncFile) Sync(ctx context.Context, backend bool) error {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.DataFile.Sync(ctx, backend)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestBlockedFileSyncDoesNotHoldServerState(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx := context.Background()
	first, err := writer.CreateData(ctx, 1, "blocked-sync", 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := writer.CreateData(ctx, 1, "independent", 0)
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
	go func() { syncDone <- first.Sync(ctx, false) }()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("file sync did not enter the blocked core call")
	}

	independentCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := second.Truncate(independentCtx, 1); err != nil {
		t.Fatalf("independent file operation serialized behind blocked sync: %v", err)
	}

	unblock()
	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatalf("blocked sync: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocked sync did not finish after release")
	}
}

func TestCanceledFileOperationStopsWaitingForFileLock(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx := context.Background()
	file, err := writer.CreateData(ctx, 1, "canceled-sync", 0)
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
	var release sync.Once
	unblock := func() { release.Do(func() { close(blocked.release) }) }
	defer unblock()

	firstDone := make(chan error, 1)
	go func() { firstDone <- file.Sync(ctx, false) }()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first file sync did not enter the blocked core call")
	}

	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := file.Sync(waitCtx, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled waiter returned %v", err)
	}

	unblock()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first sync: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first sync did not finish after release")
	}
}
