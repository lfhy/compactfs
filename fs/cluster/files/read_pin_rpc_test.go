package files

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type blockingActualStat struct {
	core.DataFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once

	closeEntered chan struct{}
	closeRelease chan struct{}
	closeOnce    sync.Once
}

func (f *blockingActualStat) Stat(ctx context.Context) (meta.Entry, error) {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.DataFile.Stat(ctx)
	case <-ctx.Done():
		return meta.Entry{}, ctx.Err()
	}
}

// CloseLocal optionally pauses inside the real close so lifecycle tests can
// observe a file already admitted by session.close. Cancellation still
// propagates and must not consume the retry owner.
func (f *blockingActualStat) CloseLocal(ctx context.Context) error {
	if f.closeEntered == nil {
		return f.DataFile.CloseLocal(ctx)
	}
	f.closeOnce.Do(func() { close(f.closeEntered) })
	select {
	case <-f.closeRelease:
		return f.DataFile.CloseLocal(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// In addition to the deterministic lifecycle matrix, exercise the same close
// failure through an actual HTTP/WebSocket server and a Local backend. Only
// the pause and the injected CloseLocal error are test wrappers; the file and
// the persistent restart both use the real storage implementation.
func TestReadPinRealRPCFailedCloseRetriesAndReopens(t *testing.T) {
	root := t.TempDir()
	fixture := newIntegrationFixture(t, root, false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	file, err := writer.CreateData(ctx, 1, "stat-close-retry", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("durable content survives a failed final close")
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	fixture.server.mu.Lock()
	shared := fixture.server.files[file.Inode()]
	failing := &failingCloseFile{DataFile: shared.file}
	failing.fail.Store(true)
	blocked := &blockingActualStat{DataFile: failing, entered: make(chan struct{}), release: make(chan struct{})}
	shared.file = blocked
	fixture.server.mu.Unlock()
	t.Cleanup(func() { failing.fail.Store(false) })
	var once sync.Once
	unblock := func() { once.Do(func() { close(blocked.release) }) }
	defer unblock()

	statDone := make(chan error, 1)
	go func() {
		_, err := file.Stat(ctx)
		statDone <- err
	}()
	select {
	case <-blocked.entered:
	case <-ctx.Done():
		t.Fatal("real file Stat did not reach the pause")
	}
	closeDone := make(chan error, 1)
	go func() {
		_, err := writer.call(ctx, "session.close", request{})
		closeDone <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		fixture.server.mu.Lock()
		closing := fixture.server.sessions[writer.session].closing
		fixture.server.mu.Unlock()
		if closing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("session close did not revoke its admission")
		}
		time.Sleep(time.Millisecond)
	}
	unblock()
	select {
	case err := <-statDone:
		if err != nil {
			t.Fatalf("stat: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("stat did not finish")
	}
	select {
	case err := <-closeDone:
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("final close did not report injected storage failure: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("session close did not finish")
	}
	fixture.server.mu.Lock()
	retained := fixture.server.files[file.Inode()] == shared && shared.refs == 1 && fixture.server.handles[file.(*File).id].file == shared
	fixture.server.mu.Unlock()
	if !retained || failing.calls.Load() != 1 {
		t.Fatalf("failed close lost retry owner: retained=%t calls=%d", retained, failing.calls.Load())
	}
	failing.fail.Store(false)
	if _, err := writer.call(ctx, "session.close", request{}); err != nil {
		t.Fatalf("close retry: %v", err)
	}
	if failing.calls.Load() != 2 {
		t.Fatalf("close retry calls=%d", failing.calls.Load())
	}
	fixture.close()

	restarted := newIntegrationFixture(t, root, false, 64<<10)
	peer := restarted.dial("writer", nil)
	entry, err := peer.Lookup(ctx, 1, "stat-close-retry")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := peer.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if n, err := reopened.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
		t.Fatalf("persistent reopen n=%d err=%v equal=%t", n, err, bytes.Equal(got, payload))
	}
}
