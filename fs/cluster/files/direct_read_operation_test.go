package files

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type blockingDirectSnapshotFile struct {
	core.DataFile
	externalFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *blockingDirectSnapshotFile) ExternalSnapshot(ctx context.Context) (meta.Entry, error) {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.externalFile.ExternalSnapshot(ctx)
	case <-ctx.Done():
		return meta.Entry{}, ctx.Err()
	}
}

// TestDirectReadAllowedDuringQuiesce preserves the read-only exemption after
// direct.read moved to the per-file handler.
func TestDirectReadAllowedDuringQuiesce(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	file, err := f.client.CreateData(ctx, 1, "direct-read-quiesce", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("read plans stay available while quiesce captures")
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}

	captureEntered := make(chan struct{})
	releaseCapture := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCapture) }) }
	defer release()
	quiesceDone := make(chan error, 1)
	go func() {
		quiesceDone <- f.server.Quiesce(ctx, func() error {
			close(captureEntered)
			<-releaseCapture
			return nil
		})
	}()
	select {
	case <-captureEntered:
	case err := <-quiesceDone:
		t.Fatalf("quiesce finished before capture: %v", err)
	case <-ctx.Done():
		t.Fatal("quiesce did not reach capture")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	r, err := file.(*File).call(probeCtx, "direct.read", request{Offset: 0, Size: int64(len(payload))})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.err(); err != nil {
		t.Fatalf("direct read during quiesce: %v", err)
	}
	if r.Direct == nil {
		t.Fatal("direct read during quiesce returned no plan")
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
}

// TestDirectReadReleasesStateLockAndCancels pauses the real direct-read
// snapshot and verifies that unrelated namespace work proceeds while the read
// owns only its shared file. Cancellation must return promptly and leave the
// file usable for a fresh read.
func TestDirectReadReleasesStateLockAndCancels(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	file, err := f.client.CreateData(ctx, 1, "direct-read-lock", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("direct read releases the namespace state lock")
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	other, err := f.peer.CreateData(ctx, 1, "direct-read-other", 0)
	if err != nil {
		t.Fatal(err)
	}

	f.server.mu.Lock()
	shared := f.server.files[file.Inode()]
	external, ok := shared.file.(externalFile)
	if !ok {
		f.server.mu.Unlock()
		t.Fatal("direct fixture file does not provide external operations")
	}
	blocked := &blockingDirectSnapshotFile{
		DataFile:     shared.file,
		externalFile: external,
		entered:      make(chan struct{}),
		release:      make(chan struct{}),
	}
	shared.file = blocked
	f.server.mu.Unlock()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(blocked.release) }) }
	defer release()

	readCtx, cancelRead := context.WithCancel(ctx)
	defer cancelRead()
	readDone := make(chan error, 1)
	go func() {
		r, err := file.(*File).call(readCtx, "direct.read", request{Offset: 0, Size: int64(len(payload))})
		if err == nil {
			err = r.err()
		}
		readDone <- err
	}()
	select {
	case <-blocked.entered:
	case err := <-readDone:
		t.Fatalf("direct read finished before snapshot blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("direct read did not reach ExternalSnapshot")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := f.peer.CreateData(probeCtx, 1, "direct-read-progress", 0); err != nil {
		t.Fatalf("unrelated create while direct read is blocked: %v", err)
	}
	if _, err := f.peer.call(probeCtx, "getattr", request{Inode: other.Inode()}); err != nil {
		t.Fatalf("unrelated getattr while direct read is blocked: %v", err)
	}
	cancelRead()
	select {
	case err := <-readDone:
		if err == nil {
			t.Fatal("canceled direct read returned success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled direct read did not return")
	}

	release()
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRetry()
	r, err := file.(*File).call(retryCtx, "direct.read", request{Offset: 0, Size: int64(len(payload))})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.err(); err != nil {
		t.Fatal(err)
	}
	if r.Direct == nil || r.Direct.Ref.RawSize != int64(len(payload)) {
		t.Fatalf("direct read after cancel returned an invalid plan")
	}
}
