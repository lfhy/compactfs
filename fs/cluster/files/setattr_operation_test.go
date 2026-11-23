package files

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type blockingSetAttrFile struct {
	core.DataFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *blockingSetAttrFile) SetAttr(ctx context.Context, a core.AttrUpdate) (meta.Entry, error) {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.DataFile.SetAttr(ctx, a)
	case <-ctx.Done():
		return meta.Entry{}, ctx.Err()
	}
}

// TestSetattrReleasesStateLockAndCancels pauses a real shared-file SetAttr and
// verifies that unrelated namespace mutations proceed and cancellation returns
// without retaining the state lock or file mutex.
func TestSetattrReleasesStateLockAndCancels(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	file, err := writer.CreateData(ctx, 1, "setattr-lock", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("setattr waits for its shared file"), 0); err != nil {
		t.Fatal(err)
	}

	fixture.server.mu.Lock()
	shared := fixture.server.files[file.Inode()]
	blocked := &blockingSetAttrFile{
		DataFile: shared.file,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	shared.file = blocked
	fixture.server.mu.Unlock()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(blocked.release) }) }
	defer release()

	setattrCtx, cancelSetattr := context.WithCancel(ctx)
	defer cancelSetattr()
	mode := uint32(0640)
	setattrDone := make(chan error, 1)
	go func() {
		_, err := writer.SetAttr(setattrCtx, file.Inode(), core.AttrUpdate{Mode: &mode})
		setattrDone <- err
	}()
	select {
	case <-blocked.entered:
	case err := <-setattrDone:
		t.Fatalf("setattr finished before the shared file blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("setattr did not reach the shared file")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.CreateData(probeCtx, 1, "setattr-progress", 0); err != nil {
		t.Fatalf("unrelated create while setattr is blocked: %v", err)
	}
	if _, err := writer.Lookup(probeCtx, 1, "setattr-progress"); err != nil {
		t.Fatalf("unrelated lookup while setattr is blocked: %v", err)
	}
	cancelSetattr()
	select {
	case err := <-setattrDone:
		if err == nil {
			t.Fatal("canceled setattr returned success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled setattr did not return")
	}

	release()
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRetry()
	entry, err := writer.SetAttr(retryCtx, file.Inode(), core.AttrUpdate{Mode: &mode})
	if err != nil {
		t.Fatal(err)
	}
	if entry.Mode&0777 != mode {
		t.Fatalf("setattr after cancel mode=%#o want %#o", entry.Mode&0777, mode)
	}
}
