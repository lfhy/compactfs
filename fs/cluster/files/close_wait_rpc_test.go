package files

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

// This exercises the actual WebSocket handler and Local backend. Only the
// Stat pause is injected; the persisted file and its restart are real.
func TestCloseWaitRealRPCCancellationAndOtherInode(t *testing.T) {
	for _, method := range []string{"file.close_local", "file.close", "file.release"} {
		t.Run(method, func(t *testing.T) {
			testCloseWaitRealRPC(t, method)
		})
	}
}

func testCloseWaitRealRPC(t *testing.T, closeMethod string) {
	root := t.TempDir()
	var armed atomic.Bool
	entered, exited := make(chan struct{}), make(chan struct{})
	fixture := newIntegrationFixtureConfigured(t, root, false, 64<<10, func(cfg *ServerConfig) {
		cfg.Keys["close-writer"] = cluster.Identity{Principal: "close-writer", SecretAccessKey: integrationSecret, Roles: []string{"client"}}
		cfg.BeginPrincipal = func(_ context.Context, p cluster.Principal) (func(), error) {
			if p.ID == "close-writer" && armed.CompareAndSwap(true, false) {
				close(entered)
				return func() { close(exited) }, nil
			}
			return func() {}, nil
		}
	})
	writer, reader := fixture.dial("close-writer", nil), fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	file, err := writer.CreateData(ctx, 1, "waiting-close", 0)
	if err != nil {
		t.Fatal(err)
	}
	other, err := writer.CreateData(ctx, 1, "other-inode", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("durable close retry after canceled server-side lock wait")
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}

	fixture.server.mu.Lock()
	shared := fixture.server.files[file.Inode()]
	blocked := &blockingActualStat{DataFile: shared.file, entered: make(chan struct{}), release: make(chan struct{})}
	shared.file = blocked
	initialTouch := fixture.server.sessions[writer.session].touched
	fixture.server.mu.Unlock()
	var once sync.Once
	unblock := func() { once.Do(func() { close(blocked.release) }) }
	defer unblock()
	statDone := make(chan error, 1)
	go func() {
		_, err := reader.call(ctx, "getattr", request{Inode: file.Inode()})
		statDone <- err
	}()
	select {
	case <-blocked.entered:
	case <-ctx.Done():
		t.Fatal("real backend Stat did not reach its pause")
	}

	armed.Store(true)
	closeCtx, cancelClose := context.WithCancel(ctx)
	defer cancelClose()
	closeDone := make(chan error, 1)
	go func() { closeDone <- file.(*File).close(closeCtx, closeMethod) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("close RPC was not admitted")
	}
	// Do not wait on s.mu here: the pre-fix server holds it while blocked on
	// the file. A timeout therefore produces an actionable negative control.
	waitCtx, stopWaiting := context.WithTimeout(ctx, 3*time.Second)
	defer stopWaiting()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
admission:
	for {
		if fixture.server.mu.TryLock() {
			touched := fixture.server.sessions[writer.session].touched
			fixture.server.mu.Unlock()
			if touched.After(initialTouch) {
				break admission
			}
		}
		select {
		case <-waitCtx.Done():
			t.Fatal("close waiter did not release state lock after admission")
		case <-tick.C:
		}
	}
	otherCtx, cancelOther := context.WithTimeout(ctx, 2*time.Second)
	_, err = reader.call(otherCtx, "getattr", request{Inode: other.Inode()})
	cancelOther()
	if err != nil {
		t.Fatalf("unrelated inode blocked behind waiting close: %v", err)
	}
	cancelClose()
	select {
	case err := <-closeDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled client close: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("close client did not return after cancellation")
	}
	select {
	case <-exited:
		// The server handler itself has exited, not just the client wait.
	case <-ctx.Done():
		t.Fatal("close RPC handler remained blocked after cancellation")
	}
	fixture.server.mu.Lock()
	retained := fixture.server.files[file.Inode()] == shared && shared.refs == 1 && fixture.server.handles[file.(*File).id].file == shared
	fixture.server.mu.Unlock()
	if !retained {
		t.Fatal("canceled waiter discarded the file or handle")
	}
	unblock()
	select {
	case err := <-statDone:
		if err != nil {
			t.Fatalf("paused Stat: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Stat did not finish after its pause")
	}
	if err := file.(*File).close(ctx, closeMethod); err != nil {
		t.Fatalf("retry close: %v", err)
	}
	if err := other.Close(ctx); err != nil {
		t.Fatal(err)
	}
	fixture.close()

	restarted := newIntegrationFixture(t, root, false, 64<<10)
	peer := restarted.dial("writer", nil)
	entry, err := peer.Lookup(ctx, 1, "waiting-close")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := peer.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if n, err := reopened.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
		t.Fatalf("persistent readback: n=%d err=%v equal=%t", n, err, bytes.Equal(got, payload))
	}
	if err := reopened.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
