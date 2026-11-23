package files

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
)

func waitMetadataSyncBarrier(t *testing.T, s *Server, want bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		err := lockContext(ctx, &s.mu)
		cancel()
		if err != nil {
			if time.Now().After(deadline) {
				t.Fatalf("metadata-sync state lock remained busy while waiting for barrier=%v", want)
			}
			continue
		}
		got := s.quiescing
		s.mu.Unlock()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("metadata-sync barrier = %v, want %v", got, want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestMetadataSyncRejectsActiveQuiesce verifies that a metadata flush cannot
// install a second storage barrier while Quiesce owns one, and that the RPC
// becomes usable again after Quiesce releases it.
func TestMetadataSyncRejectsActiveQuiesce(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)

	captureEntered := make(chan struct{})
	releaseCapture := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCapture) }) }
	t.Cleanup(release)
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
	case err := <-quiesceDone:
		t.Fatalf("quiesce finished before capture: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not reach capture")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if err := writer.SyncMetadata(probeCtx); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("metadata sync during quiesce = %v, want EBUSY", err)
	}
	release()
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not return")
	}
	if err := writer.SyncMetadata(probeCtx); err != nil {
		t.Fatalf("metadata sync after quiesce: %v", err)
	}
}

// TestMetadataSyncDoesNotHoldServerState pauses a real queued bbolt writer and
// verifies that the production SyncMetadata RPC stops admitting mutations
// without holding Server.mu across the engine flush.
func TestMetadataSyncDoesNotHoldServerState(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	updater, ok := fixture.storage.Namespace().Store().Engine.(meta.AsyncUpdater)
	if !ok {
		t.Fatal("default test engine does not expose the production async update path")
	}

	callbackEntered := make(chan struct{})
	callbackDone := make(chan struct{})
	releaseUpdate := make(chan error, 1)
	updateCtx, cancelUpdate := context.WithCancel(context.Background())
	defer func() {
		cancelUpdate()
		select {
		case releaseUpdate <- nil:
		default:
		}
	}()
	if err := updater.UpdateAsync(updateCtx, func(meta.Tx) error {
		close(callbackEntered)
		defer close(callbackDone)
		select {
		case err := <-releaseUpdate:
			return err
		case <-updateCtx.Done():
			return updateCtx.Err()
		}
	}); err != nil {
		cancelUpdate()
		t.Fatal(err)
	}
	select {
	case <-callbackEntered:
	case <-time.After(5 * time.Second):
		cancelUpdate()
		t.Fatal("metadata writer did not enter its queued callback")
	}

	syncCtx, cancelSync := context.WithCancel(context.Background())
	defer cancelSync()
	syncDone := make(chan error, 1)
	go func() { syncDone <- writer.SyncMetadata(syncCtx) }()
	waitMetadataSyncBarrier(t, fixture.server, true)

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "missing-during-metadata-sync"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("read during metadata sync = %v, want not found", err)
	}
	if _, err := writer.CreateData(probeCtx, 1, "metadata-sync-new-file", 0); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("mutation during metadata sync = %v, want EBUSY", err)
	}

	cancelSync()
	select {
	case err := <-syncDone:
		if err == nil {
			t.Fatal("canceled metadata sync returned success")
		}
	case <-time.After(5 * time.Second):
		releaseUpdate <- nil
		t.Fatal("canceled metadata sync did not return")
	}
	waitMetadataSyncBarrier(t, fixture.server, false)

	releaseUpdate <- nil
	select {
	case <-callbackDone:
	case <-time.After(5 * time.Second):
		t.Fatal("metadata writer callback did not finish")
	}
	cancelUpdate()

	for {
		if _, err := writer.CreateData(probeCtx, 1, "metadata-sync-after-cancel", 0); err == nil {
			break
		} else if !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("mutation after canceled metadata sync: %v", err)
		}
		select {
		case <-probeCtx.Done():
			t.Fatalf("canceled metadata sync retained its barrier: %v", probeCtx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	finalCtx, cancelFinal := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelFinal()
	if err := writer.SyncMetadata(finalCtx); err != nil {
		t.Fatalf("metadata sync after drained writer: %v", err)
	}
}
