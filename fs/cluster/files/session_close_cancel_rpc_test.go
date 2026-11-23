package files

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// This uses the real HTTP/WebSocket server, Local backend, and persistent
// reopen. The only injected pause is a shared-file Stat. Canceling
// session.close while it waits for that file must release the handler without
// consuming the session's handles, allowing an explicit retry to finish.
func TestSessionCloseCancellationWhileWaitingFileLockRetainsOwnership(t *testing.T) {
	root := t.TempDir()
	fixture := newIntegrationFixture(t, root, false, 64<<10)
	writer, reader := fixture.dial("writer", nil), fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	file, err := writer.CreateData(ctx, 1, "cancel-while-waiting", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("canceling a close waiter must not consume its retry owner")
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}

	fixture.server.mu.Lock()
	shared := fixture.server.files[file.Inode()]
	blocking := &blockingActualStat{
		DataFile:     shared.file,
		entered:      make(chan struct{}),
		release:      make(chan struct{}),
		closeEntered: make(chan struct{}),
		closeRelease: make(chan struct{}),
	}
	shared.file = blocking
	fixture.server.mu.Unlock()

	var releaseOnce, closeReleaseOnce sync.Once
	releaseStat := func() { releaseOnce.Do(func() { close(blocking.release) }) }
	releaseClose := func() { closeReleaseOnce.Do(func() { close(blocking.closeRelease) }) }
	defer releaseStat()
	defer releaseClose()

	statDone := make(chan error, 1)
	go func() {
		_, err := reader.call(ctx, "getattr", request{Inode: file.Inode()})
		statDone <- err
	}()
	select {
	case <-blocking.entered:
	case <-ctx.Done():
		t.Fatal("blocking Stat did not reach the shared file")
	}

	closeCtx, cancelClose := context.WithCancel(ctx)
	defer cancelClose()
	closeDone := make(chan error, 1)
	go func() {
		_, err := writer.call(closeCtx, "session.close", request{})
		closeDone <- err
	}()
	waitCtx, stopWaiting := context.WithTimeout(ctx, 3*time.Second)
	defer stopWaiting()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		fixture.server.mu.Lock()
		v, present := fixture.server.sessions[writer.session]
		fixture.server.mu.Unlock()
		if present && v.closing {
			break
		}
		select {
		case <-waitCtx.Done():
			t.Fatal("session.close did not revoke the session before its file-lock wait")
		case <-tick.C:
		}
	}

	cancelClose()
	select {
	case err := <-closeDone:
		if err == nil {
			t.Fatal("canceled session.close was acknowledged")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled session.close error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("session.close did not return after cancellation")
	}

	select {
	case <-blocking.closeEntered:
		t.Fatal("canceled close reached core CloseLocal while Stat held the file lock")
	default:
	}
	fixture.server.mu.Lock()
	v, sessionPresent := fixture.server.sessions[writer.session]
	handlePresent := fixture.server.handles[file.(*File).id].file == shared
	retained := fixture.server.files[file.Inode()] == shared && shared.refs == 1 && handlePresent
	fixture.server.mu.Unlock()
	if !sessionPresent || !v.closing || !retained {
		t.Fatalf("canceled close lost retry owner: session=%t closing=%t file/handle=%t", sessionPresent, v.closing, retained)
	}

	releaseStat()
	select {
	case err := <-statDone:
		if err != nil {
			t.Fatalf("paused Stat: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("paused Stat did not finish")
	}

	retryDone := make(chan error, 1)
	go func() {
		_, err := writer.call(ctx, "session.close", request{})
		retryDone <- err
	}()
	select {
	case <-blocking.closeEntered:
	case <-ctx.Done():
		t.Fatal("close retry did not reach core CloseLocal")
	}
	releaseClose()
	select {
	case err := <-retryDone:
		if err != nil {
			t.Fatalf("session close retry: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("session close retry did not finish")
	}
	fixture.server.mu.Lock()
	_, sessionPresent = fixture.server.sessions[writer.session]
	_, handlePresent = fixture.server.handles[file.(*File).id]
	fixture.server.mu.Unlock()
	if sessionPresent || handlePresent {
		t.Fatalf("successful retry retained owner: session=%t handle=%t", sessionPresent, handlePresent)
	}
	fixture.close()

	restarted := newIntegrationFixture(t, root, false, 64<<10)
	peer := restarted.dial("writer", nil)
	entry, err := peer.Lookup(ctx, 1, "cancel-while-waiting")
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
}
