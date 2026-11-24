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

// blockingRemove decorates the real core filesystem and holds the first Remove
// after server admission but before the namespace/Store/Authority commit.
type blockingRemove struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingRemove) Remove(ctx context.Context, inode uint64) error {
	first := false
	b.once.Do(func() {
		first = true
		close(b.entered)
	})
	if first {
		select {
		case <-b.release:
		case <-ctx.Done():
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return b.Access.Remove(ctx, inode)
}

func newBlockingRemoveFixture(t *testing.T) (*integrationFixture, *blockingRemove) {
	t.Helper()
	var blocked *blockingRemove
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		blocked = &blockingRemove{
			Access:  config.FileSystem,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

func newRemoveTarget(t *testing.T, writer *Client, name string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entry, err := writer.Create(ctx, 1, name, meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return entry.Inode
}

func waitRemoveResult(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

func installIdleRemoveTarget(t *testing.T, fixture *integrationFixture, name string, gate *blockingCloseGate) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	data, err := fixture.storage.CreateData(ctx, 1, name, 0)
	if err != nil {
		t.Fatal(err)
	}
	inode := data.Inode()
	file := data
	if gate != nil {
		file = &blockingCloseData{DataFile: data, gate: gate}
	}
	fixture.server.mu.Lock()
	fixture.server.files[inode] = &sharedFile{file: file}
	fixture.server.mu.Unlock()
	t.Cleanup(func() {
		fixture.server.mu.Lock()
		entry := fixture.server.files[inode]
		delete(fixture.server.files, inode)
		fixture.server.mu.Unlock()
		if entry != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = entry.file.CloseLocal(closeCtx)
		}
	})
	return inode
}

// TestRemoveReleasesStateLock pauses the real core removal and verifies that
// unrelated lookup and create_data requests proceed while the namespace/Store
// commit runs outside Server.mu.
func TestRemoveReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingRemoveFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newRemoveTarget(t, writer, "remove-progress")

	removed := make(chan error, 1)
	go func() { removed <- writer.Remove(ctx, inode) }()
	select {
	case <-blocked.entered:
	case err := <-removed:
		t.Fatalf("remove finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("remove did not reach the core filesystem")
	}
	fixture.server.mu.Lock()
	mutations := fixture.server.mutationOps
	fixture.server.mu.Unlock()
	if mutations == 0 {
		t.Fatal("blocked core remove was not counted as a mutation")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "remove-progress"); err != nil {
		t.Fatalf("lookup while remove is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "remove-unrelated", 0)
	if err != nil {
		t.Fatalf("create_data while remove is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close unrelated data while remove is blocked: %v", err)
	}

	release()
	if err := waitRemoveResult(t, removed, "remove"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := writer.Lookup(ctx, 1, "remove-progress"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("removed name lookup: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRemoveClosesIdleSharedFileOutsideStateLock installs a real core DataFile
// as a zero-reference cache entry, then pauses its CloseLocal. Lookup and an
// independent create_data must proceed while remove waits outside Server.mu.
func TestRemoveClosesIdleSharedFileOutsideStateLock(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	gate := &blockingCloseGate{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	inode := installIdleRemoveTarget(t, fixture, "remove-idle-close", gate)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	removed := make(chan error, 1)
	go func() { removed <- writer.Remove(ctx, inode) }()
	select {
	case <-gate.entered:
	case err := <-removed:
		t.Fatalf("remove finished before idle CloseLocal blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("remove did not reach idle CloseLocal")
	}

	fixture.server.mu.Lock()
	f := fixture.server.files[inode]
	retiring := f != nil && f.retiring
	fixture.server.mu.Unlock()
	if !retiring {
		t.Fatal("idle shared file was not marked retiring")
	}
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "remove-idle-close"); err != nil {
		t.Fatalf("lookup while idle CloseLocal is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "remove-idle-probe", 0)
	if err != nil {
		t.Fatalf("create_data while idle CloseLocal is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close probe: %v", err)
	}

	release()
	if err := waitRemoveResult(t, removed, "remove with idle close"); err != nil {
		t.Fatalf("remove with idle close: %v", err)
	}
	fixture.server.mu.Lock()
	_, cached := fixture.server.files[inode]
	fixture.server.mu.Unlock()
	if cached {
		t.Fatal("removed idle shared file remains cached")
	}
	if _, err := writer.Lookup(ctx, 1, "remove-idle-close"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("removed idle name lookup: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRemoveIdleCloseFailureRetries keeps a failed idle close cached and does
// not execute the namespace deletion. A later remove retries CloseLocal and
// only then commits the inode removal.
func TestRemoveIdleCloseFailureRetries(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	gate := &blockingCloseGate{
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		failures: 1,
	}
	inode := installIdleRemoveTarget(t, fixture, "remove-idle-retry", gate)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := writer.Remove(ctx, inode); !errors.Is(err, syscall.EIO) {
		t.Fatalf("first remove with failing idle close = %v, want EIO", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	if _, err := writer.Lookup(ctx, 1, "remove-idle-retry"); err != nil {
		t.Fatalf("failed idle close removed the namespace entry: %v", err)
	}
	fixture.server.mu.Lock()
	f := fixture.server.files[inode]
	retiring := f != nil && f.retiring
	fixture.server.mu.Unlock()
	if f == nil || retiring {
		t.Fatalf("failed idle close cache state: file=%p retiring=%v", f, retiring)
	}

	close(gate.release)
	if err := writer.Remove(ctx, inode); err != nil {
		t.Fatalf("retry remove: %v", err)
	}
	if _, err := writer.Lookup(ctx, 1, "remove-idle-retry"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("retry left the namespace entry: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRemoveQuiesceAdmission verifies that an admitted core removal is pinned
// by the mutation counter, rejects a new remove during the barrier, and does
// not block read-only namespace lookup.
func TestRemoveQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockingRemoveFixture(t)
	writer := fixture.dial("writer", nil)
	reader := fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newRemoveTarget(t, writer, "remove-quiesce")

	removed := make(chan error, 1)
	go func() { removed <- writer.Remove(ctx, inode) }()
	select {
	case <-blocked.entered:
	case err := <-removed:
		t.Fatalf("remove finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("remove did not reach the core filesystem")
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
	if err := writer.Remove(probeCtx, inode); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("remove during quiesce = %v, want EBUSY", err)
	}
	if _, err := reader.Lookup(probeCtx, 1, "remove-quiesce"); err != nil {
		t.Fatalf("lookup during quiesce: %v", err)
	}
	select {
	case err := <-quiesceDone:
		t.Fatalf("quiesce completed while remove was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	release()
	if err := waitRemoveResult(t, removed, "remove"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after remove: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain remove")
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestRemoveCancellationRecovers proves that cancellation before the core
// commit releases the mutation pin without deleting the inode, and that a
// later admitted remove can retry the same inode.
func TestRemoveCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockingRemoveFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newRemoveTarget(t, writer, "remove-cancel")

	removeCtx, cancelRemove := context.WithTimeout(ctx, 300*time.Millisecond)
	removed := make(chan error, 1)
	go func() { removed <- writer.Remove(removeCtx, inode) }()
	select {
	case <-blocked.entered:
	case err := <-removed:
		cancelRemove()
		t.Fatalf("remove finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		cancelRemove()
		t.Fatal("remove did not reach the core filesystem")
	}
	err := waitRemoveResult(t, removed, "canceled remove")
	cancelRemove()
	if err == nil {
		t.Fatal("canceled remove returned success")
	}
	// As with the other asynchronous cancel-frame tests, wait for the admitted
	// remove to unwind before releasing the blocked core commit. If the frame
	// was lost, the operation completes atomically and the branch below
	// asserts that fact instead of pretending the inode survived.
	canceled := waitMutationDrainedBounded(fixture.server, 2*time.Second)
	release()
	waitServerMutationsDrained(t, fixture.server)
	if !canceled {
		if _, err := writer.Lookup(ctx, 1, "remove-cancel"); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("completed remove left the name: %v", err)
		}
		assertOpenState(t, fixture.server, 0, 0)
		return
	}
	if _, err := writer.Lookup(ctx, 1, "remove-cancel"); err != nil {
		t.Fatalf("canceled remove deleted the inode: %v", err)
	}

	retryCtx, cancelRetry := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRetry()
	if err := writer.Remove(retryCtx, inode); err != nil {
		t.Fatalf("retry remove: %v", err)
	}
	if _, err := writer.Lookup(retryCtx, 1, "remove-cancel"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("retried remove left the name: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}
