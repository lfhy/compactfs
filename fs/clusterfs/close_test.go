package clusterfs

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

var errCloseInjected = errors.New("injected close failure")

type failingCloseFile struct {
	core.DataFile
	fail  atomic.Bool
	calls atomic.Int32
}

func (f *failingCloseFile) CloseLocal(ctx context.Context) error {
	f.calls.Add(1)
	if f.fail.Load() {
		return errCloseInjected
	}
	return f.DataFile.CloseLocal(ctx)
}

func TestServerCloseRetainsFailedFileAndRetriesAfterRPCStops(t *testing.T) {
	root := t.TempDir()
	f := newIntegrationFixture(t, root, false, 64<<10)
	c := f.dial("writer", nil)
	// The test intentionally shuts the server down while this client is live.
	// Its subsequent transport error is asserted below, outside fixture cleanup.
	f.clients = nil
	defer c.Close()
	ctx := context.Background()
	file, err := c.CreateData(ctx, 1, "close-retry", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("pending tail must remain owned after failed close")
	if _, err := file.WriteAt(ctx, want, 123); err != nil {
		t.Fatal(err)
	}
	f.server.mu.Lock()
	shared := f.server.files[file.Inode()]
	wrapped := &failingCloseFile{DataFile: shared.file}
	wrapped.fail.Store(true)
	shared.file = wrapped
	f.server.mu.Unlock()
	t.Cleanup(func() { wrapped.fail.Store(false) })
	for attempt := range 2 {
		closeCtx, cancel := context.WithTimeout(ctx, time.Second)
		err := f.server.Close(closeCtx)
		cancel()
		if !errors.Is(err, errCloseInjected) {
			t.Fatalf("close attempt %d: %v", attempt, err)
		}
		if calls := wrapped.calls.Load(); calls != int32(attempt+1) {
			t.Fatalf("one Close attempted the same file multiple times: calls=%d", calls)
		}
		f.server.mu.Lock()
		retained := f.server.files[file.Inode()] == shared && len(f.server.handles) == 1 && len(f.server.sessions) == 1
		f.server.mu.Unlock()
		if !retained {
			t.Fatal("failed close discarded the file or its owning handle/session")
		}
	}
	// A disconnected RPC client must stop its heartbeat and finish Close promptly.
	clientClosed := make(chan error, 1)
	go func() { clientClosed <- c.Close() }()
	select {
	case err := <-clientClosed:
		if err == nil {
			t.Fatal("lost control connection incorrectly confirmed session close")
		}
	case <-time.After(time.Second):
		t.Fatal("client Close hung after the server closed its control connection")
	}
	wrapped.fail.Store(false)
	if err := f.server.Close(ctx); err != nil {
		t.Fatalf("retry with healthy storage: %v", err)
	}
	f.server.mu.Lock()
	remaining := len(f.server.files) + len(f.server.handles) + len(f.server.sessions) + len(f.server.plans)
	f.server.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("successful retry retained %d resources", remaining)
	}
	if err := f.server.Close(ctx); err != nil || wrapped.calls.Load() != 3 {
		t.Fatalf("repeated successful Close: err=%v calls=%d", err, wrapped.calls.Load())
	}
	f.close()
	restarted := newIntegrationFixture(t, root, false, 64<<10)
	peer := restarted.dial("writer", nil)
	entry, err := peer.Lookup(ctx, 1, "close-retry")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := peer.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 123+len(want))
	if _, err := reopened.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got[:123], make([]byte, 123)) || !bytes.Equal(got[123:], want) {
		t.Fatalf("retry lost pending sparse tail after persistent restart: %v", err)
	}
	if err := reopened.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestServerCloseCanceledContextDoesNotWaitForReaper(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	// Hold an unfinished server task to exercise the shutdown deadline boundary.
	f.server.wg.Add(1)
	var released sync.Once
	release := func() { released.Do(f.server.wg.Done) }
	defer release()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	finished := make(chan error, 1)
	go func() { finished <- f.server.Close(ctx) }()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled shutdown: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled shutdown waited for an unfinished task")
	}
	// Also expire a live context after RPC shutdown has already completed, so
	// cancellation must interrupt the wait for the remaining server task.
	deadlineCtx, stop := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer stop()
	go func() { finished <- f.server.Close(deadlineCtx) }()
	select {
	case err := <-finished:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("deadline while waiting for reaper: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not stop waiting when its live context expired")
	}
	release()
	if err := f.server.Close(context.Background()); err != nil {
		t.Fatalf("shutdown retry after task completed: %v", err)
	}
}

func TestServerCloseDeadlineWhileHTTPWriteOwnsFileLock(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	c := f.dial("writer", nil)
	file, err := c.CreateData(context.Background(), 1, "inflight", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Retain a file exactly as the FUSE Release cache does, then emulate the
	// short exclusive section of an already admitted HTTP write.
	local, err := f.storage.OpenData(context.Background(), file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	shared := &sharedFile{file: local}
	f.server.mu.Lock()
	f.server.files[file.Inode()] = shared
	f.server.mu.Unlock()
	shared.mu.Lock()
	var unlocked sync.Once
	unlock := func() { unlocked.Do(shared.mu.Unlock) }
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- f.server.Close(ctx) }()
	select {
	case err := <-finished:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("in-flight write close deadline: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close ignored its deadline while waiting for a file lock")
	}
	unlock()
	if err := f.server.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestClientCloseAfterAbruptControlDisconnect(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	c := f.dial("writer", nil)
	f.clients = nil
	defer c.Close()
	f.http.CloseClientConnections()
	// HTTP upgrade connections are owned by RPC, so close them as a failed
	// server process would rather than relying on net/http's idle connection set.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := f.server.rpc.Close(ctx); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- c.Close() }()
	select {
	case err := <-finished:
		if err == nil {
			t.Fatal("abrupt disconnect unexpectedly acknowledged session close")
		}
	case <-time.After(time.Second):
		t.Fatal("Client.Close hung after an abrupt control disconnect")
	}
	if transport, ok := c.http.Transport.(*http.Transport); ok {
		transport.CloseIdleConnections()
	}
}
