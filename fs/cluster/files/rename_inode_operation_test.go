package files

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// blockingRename decorates the real core filesystem. It pauses exactly one
// inode rename after the server admission released Server.mu and before the
// namespace/Store/Authority transaction runs.
type blockingRename struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingRename) pause(ctx context.Context) error {
	first := false
	b.once.Do(func() {
		first = true
		close(b.entered)
	})
	if !first {
		return nil
	}
	select {
	case <-b.release:
	case <-ctx.Done():
	}
	return ctx.Err()
}

func (b *blockingRename) Rename(ctx context.Context, inode, parent uint64, name string) error {
	if err := b.pause(ctx); err != nil {
		return err
	}
	return b.Access.Rename(ctx, inode, parent, name)
}

func newBlockingRenameFixture(t *testing.T) (*integrationFixture, *blockingRename) {
	t.Helper()
	var blocked *blockingRename
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		blocked = &blockingRename{
			Access:  config.FileSystem,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

// TestRenameReleasesStateLock pauses the real core inode rename and verifies
// that lookup and an independent create_data proceed while the namespace
// transaction runs outside Server.mu.
func TestRenameReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingRenameFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newRenameTarget(t, writer, "rename-source")

	renamed := make(chan error, 1)
	go func() { renamed <- writer.Rename(ctx, inode, 1, "rename-dst") }()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		t.Fatalf("rename finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("rename did not reach the core filesystem")
	}
	fixture.server.mu.Lock()
	mutations := fixture.server.mutationOps
	fixture.server.mu.Unlock()
	if mutations == 0 {
		t.Fatal("blocked core rename was not counted as a mutation")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "rename-source"); err != nil {
		t.Fatalf("lookup while rename is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "rename-probe", 0)
	if err != nil {
		t.Fatalf("create_data while rename is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close probe: %v", err)
	}

	release()
	if err := waitRenameResult(t, renamed, "rename"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	moved, err := writer.Lookup(ctx, 1, "rename-dst")
	if err != nil || moved.Inode != inode {
		t.Fatalf("moved entry: %+v err=%v", moved, err)
	}
	if _, err := writer.Lookup(ctx, 1, "rename-source"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("old name after rename: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameQuiesceAdmission verifies that an admitted core rename is pinned by
// the mutation counter, rejects a new rename during the barrier, and does not
// block read-only lookup.
func TestRenameQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockingRenameFixture(t)
	writer := fixture.dial("writer", nil)
	reader := fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newRenameTarget(t, writer, "rename-quiesce")
	other := newRenameTarget(t, writer, "rename-quiesce-other")

	renamed := make(chan error, 1)
	go func() { renamed <- writer.Rename(ctx, inode, 1, "rename-quiesce-dst") }()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		t.Fatalf("rename finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("rename did not reach the core filesystem")
	}

	quiesceDone := make(chan error, 1)
	go func() {
		finish, err := fixture.server.beginQuiesce(ctx)
		if err == nil {
			defer finish()
		}
		quiesceDone <- err
	}()
	waitNamespaceQuiescing(t, fixture.server)

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if err := writer.Rename(probeCtx, other, 1, "rename-quiesce-other-dst"); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("rename during quiesce = %v, want EBUSY", err)
	}
	if _, err := reader.Lookup(probeCtx, 1, "rename-quiesce"); err != nil {
		t.Fatalf("lookup during quiesce: %v", err)
	}
	select {
	case err := <-quiesceDone:
		t.Fatalf("quiesce completed while rename was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	release()
	if err := waitRenameResult(t, renamed, "rename"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after rename: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain rename")
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestRenameCancellationRecovers proves that cancellation before the core
// commit releases the mutation pin without moving the entry, and that a later
// admitted rename can retry.
func TestRenameCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockingRenameFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newRenameTarget(t, writer, "rename-cancel")

	renameCtx, cancelRename := context.WithTimeout(ctx, 300*time.Millisecond)
	renamed := make(chan error, 1)
	go func() { renamed <- writer.Rename(renameCtx, inode, 1, "rename-cancel-dst") }()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		cancelRename()
		t.Fatalf("rename finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		cancelRename()
		t.Fatal("rename did not reach the core filesystem")
	}
	err := waitRenameResult(t, renamed, "canceled rename")
	cancelRename()
	if err == nil {
		t.Fatal("canceled rename returned success")
	}
	// The client returns before the server consumes the asynchronous cancel
	// frame; keep the commit blocked until the admitted rename has unwound.
	canceled := waitMutationDrainedBounded(fixture.server, 5*time.Second)
	release()
	waitServerMutationsDrained(t, fixture.server)
	if !canceled {
		// The best-effort cancel frame was not consumed before the block was
		// released: the admitted rename must still complete atomically.
		if got, err := writer.Lookup(ctx, 1, "rename-cancel-dst"); err != nil || got.Inode != inode {
			t.Fatalf("canceled rename lost the entry: %+v err=%v", got, err)
		}
		return
	}
	if _, err := writer.Lookup(ctx, 1, "rename-cancel"); err != nil {
		t.Fatalf("canceled rename moved the entry: %v", err)
	}

	retryCtx, cancelRetry := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRetry()
	if err := writer.Rename(retryCtx, inode, 1, "rename-cancel-dst"); err != nil {
		t.Fatalf("retry rename: %v", err)
	}
	if got, err := writer.Lookup(retryCtx, 1, "rename-cancel-dst"); err != nil || got.Inode != inode {
		t.Fatalf("retried rename did not move the entry: %+v err=%v", got, err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameClosesIdleDestinationOutsideStateLock installs a real core DataFile
// as the zero-reference replacement target and pauses its CloseLocal. Lookup and
// create_data must proceed while rename waits outside Server.mu, the destination
// must be observably retiring, and only a successful close may drop the cache
// entry and publish the moved inode at the destination name.
func TestRenameClosesIdleDestinationOutsideStateLock(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	gate := &blockingCloseGate{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sourceInode := newRenameTarget(t, writer, "rename-idle-source")
	targetInode := installIdleRemoveTarget(t, fixture, "rename-idle-dst", gate)

	renamed := make(chan error, 1)
	go func() { renamed <- writer.Rename(ctx, sourceInode, 1, "rename-idle-dst") }()
	select {
	case <-gate.entered:
	case err := <-renamed:
		t.Fatalf("rename finished before idle CloseLocal blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("rename did not reach idle CloseLocal")
	}

	fixture.server.mu.Lock()
	f := fixture.server.files[targetInode]
	retiring := f != nil && f.retiring
	fixture.server.mu.Unlock()
	if !retiring {
		t.Fatal("idle destination was not marked retiring")
	}
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "rename-idle-dst"); err != nil {
		t.Fatalf("lookup while idle CloseLocal is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "rename-idle-probe", 0)
	if err != nil {
		t.Fatalf("create_data while idle CloseLocal is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close probe: %v", err)
	}
	other := newRenameTarget(t, writer, "rename-idle-other")
	if err := writer.Rename(probeCtx, other, 1, "rename-idle-dst"); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("rename into a retiring destination = %v, want EAGAIN", err)
	}

	release()
	if err := waitRenameResult(t, renamed, "rename with idle close"); err != nil {
		t.Fatalf("rename with idle close: %v", err)
	}
	fixture.server.mu.Lock()
	_, cached := fixture.server.files[targetInode]
	fixture.server.mu.Unlock()
	if cached {
		t.Fatal("replaced idle shared file remains cached")
	}
	moved, err := writer.Lookup(ctx, 1, "rename-idle-dst")
	if err != nil || moved.Inode != sourceInode {
		t.Fatalf("destination after replace: %+v err=%v", moved, err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameIdleCloseFailureRetries keeps a failed destination close cached,
// leaves the namespace untouched, and lets a later rename retry.
func TestRenameIdleCloseFailureRetries(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	gate := &blockingCloseGate{
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		failures: 1,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sourceInode := newRenameTarget(t, writer, "rename-retry-source")
	targetInode := installIdleRemoveTarget(t, fixture, "rename-retry-dst", gate)

	if err := writer.Rename(ctx, sourceInode, 1, "rename-retry-dst"); !errors.Is(err, syscall.EIO) {
		t.Fatalf("rename with failing idle close = %v, want EIO", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	if got, err := writer.Lookup(ctx, 1, "rename-retry-dst"); err != nil || got.Inode != targetInode {
		t.Fatalf("failed close replaced the destination: %+v err=%v", got, err)
	}
	if got, err := writer.Lookup(ctx, 1, "rename-retry-source"); err != nil || got.Inode != sourceInode {
		t.Fatalf("failed close moved the source: %+v err=%v", got, err)
	}
	fixture.server.mu.Lock()
	f := fixture.server.files[targetInode]
	retiring := f != nil && f.retiring
	fixture.server.mu.Unlock()
	if f == nil || retiring {
		t.Fatalf("failed idle close cache state: file=%p retiring=%v", f, retiring)
	}

	close(gate.release)
	if err := writer.Rename(ctx, sourceInode, 1, "rename-retry-dst"); err != nil {
		t.Fatalf("retry rename: %v", err)
	}
	if got, err := writer.Lookup(ctx, 1, "rename-retry-dst"); err != nil || got.Inode != sourceInode {
		t.Fatalf("retry destination: %+v err=%v", got, err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameSourceSyncBlocksStateLock pauses the source Sync. Lookup and
// create_data must proceed, and the source shared file must stay locked across
// the namespace commit so no direct write can flush a stale name afterwards.
func TestRenameSourceSyncBlocksStateLock(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newRenameTarget(t, writer, "rename-sync")
	data, err := fixture.storage.OpenData(ctx, inode)
	if err != nil {
		t.Fatal(err)
	}
	blocked := &blockingSyncFile{DataFile: data, entered: make(chan struct{}), release: make(chan struct{})}
	shared := &sharedFile{file: blocked}
	fixture.server.mu.Lock()
	fixture.server.files[inode] = shared
	fixture.server.mu.Unlock()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	t.Cleanup(func() {
		fixture.server.mu.Lock()
		delete(fixture.server.files, inode)
		fixture.server.mu.Unlock()
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		_ = data.CloseLocal(closeCtx)
	})

	renamed := make(chan error, 1)
	go func() { renamed <- writer.Rename(ctx, inode, 1, "rename-sync-dst") }()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		t.Fatalf("rename finished before the source Sync blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("rename did not reach the source Sync")
	}
	if shared.mu.TryLock() {
		shared.mu.Unlock()
		t.Fatal("source shared file was not locked across the rename commit")
	}
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "rename-sync"); err != nil {
		t.Fatalf("lookup while the source Sync is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "rename-sync-probe", 0)
	if err != nil {
		t.Fatalf("create_data while the source Sync is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close probe: %v", err)
	}

	release()
	if err := waitRenameResult(t, renamed, "rename with source Sync"); err != nil {
		t.Fatalf("rename with source Sync: %v", err)
	}
	if got, err := writer.Lookup(ctx, 1, "rename-sync-dst"); err != nil || got.Inode != inode {
		t.Fatalf("destination after synced rename: %+v err=%v", got, err)
	}
	// Drop the test-only cache entry before the shared-state assertions.
	fixture.server.mu.Lock()
	delete(fixture.server.files, inode)
	fixture.server.mu.Unlock()
	closeCtx, closeCancel := context.WithTimeout(ctx, 5*time.Second)
	if err := data.CloseLocal(closeCtx); err != nil {
		closeCancel()
		t.Fatalf("close installed source data: %v", err)
	}
	closeCancel()
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameOpenHandleTailFlushKeepsNewName keeps a source handle open across
// the rename, writes through it afterwards, and verifies that the tail flush
// lands on the renamed entry without resurrecting the old name.
func TestRenameOpenHandleTailFlushKeepsNewName(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	head := []byte("head-before-rename")
	tail := []byte("tail-after-rename")
	data, err := writer.CreateData(ctx, 1, "rename-tail", int64(len(head)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := data.WriteAt(ctx, head, 0); err != nil {
		t.Fatalf("write head: %v", err)
	}
	if err := data.Sync(ctx, true); err != nil {
		t.Fatalf("sync head: %v", err)
	}

	if err := writer.Rename(ctx, data.Inode(), 1, "rename-tail-moved"); err != nil {
		t.Fatalf("rename with an open handle: %v", err)
	}
	if _, err := writer.Lookup(ctx, 1, "rename-tail"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("old name after rename: %v", err)
	}

	if _, err := data.WriteAt(ctx, tail, int64(len(head))); err != nil {
		t.Fatalf("write tail after rename: %v", err)
	}
	if err := data.Sync(ctx, true); err != nil {
		t.Fatalf("sync tail after rename: %v", err)
	}
	if err := data.Close(ctx); err != nil {
		t.Fatalf("close moved handle: %v", err)
	}
	if _, err := writer.Lookup(ctx, 1, "rename-tail"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("tail flush resurrected the old name: %v", err)
	}
	got := readRemoteVersionFile(t, ctx, writer, "rename-tail-moved", len(head)+len(tail))
	want := append(append([]byte{}, head...), tail...)
	if string(got) != string(want) {
		t.Fatalf("moved content = %q, want %q", got, want)
	}
	waitServerMutationsDrained(t, fixture.server)
}
