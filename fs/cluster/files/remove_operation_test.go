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
	release()
	waitServerMutationsDrained(t, fixture.server)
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
