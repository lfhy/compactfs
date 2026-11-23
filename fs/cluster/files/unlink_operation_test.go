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

// blockingUnlink decorates the real core filesystem. It pauses exactly one
// namespace unlink, or one conditional unlink commit, after the server admission
// has released Server.mu and before the namespace/Store/Authority commit runs.
type blockingUnlink struct {
	core.Access
	versions core.VersionedPathAccess
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	cas      bool
}

func (b *blockingUnlink) pause(ctx context.Context) error {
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

func (b *blockingUnlink) Unlink(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind) error {
	if !b.cas {
		if err := b.pause(ctx); err != nil {
			return err
		}
	}
	return b.Access.Unlink(ctx, parent, name, kind)
}

func (b *blockingUnlink) EntryVersion(ctx context.Context, parent uint64, name string) (meta.EntryVersion, error) {
	return b.versions.EntryVersion(ctx, parent, name)
}

func (b *blockingUnlink) RenameEntryCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, target meta.EntryVersion) error {
	return b.versions.RenameEntryCAS(ctx, parent, name, newParent, newName, source, target)
}

func (b *blockingUnlink) UnlinkEntryCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion) error {
	if b.cas {
		if err := b.pause(ctx); err != nil {
			return err
		}
	}
	return b.versions.UnlinkEntryCAS(ctx, parent, name, kind, expected)
}

func newBlockingUnlinkFixture(t *testing.T, cas bool) (*integrationFixture, *blockingUnlink) {
	t.Helper()
	var blocked *blockingUnlink
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		versions, ok := config.FileSystem.(core.VersionedPathAccess)
		if !ok {
			t.Fatalf("fixture filesystem does not implement path versioning: %T", config.FileSystem)
		}
		blocked = &blockingUnlink{
			Access:   config.FileSystem,
			versions: versions,
			entered:  make(chan struct{}),
			release:  make(chan struct{}),
			cas:      cas,
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

func waitUnlinkResult(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

func newUnlinkTarget(t *testing.T, writer *Client, name string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entry, err := writer.Create(ctx, 1, name, meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return entry.Inode
}

// TestUnlinkReleasesStateLock pauses the real core unlink and verifies that
// lookup and an independent create_data proceed while the namespace commit runs
// outside Server.mu.
func TestUnlinkReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingUnlinkFixture(t, false)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	newUnlinkTarget(t, writer, "unlink-progress")

	unlinked := make(chan error, 1)
	go func() { unlinked <- writer.Unlink(ctx, 1, "unlink-progress", meta.UnlinkNonDirectory) }()
	select {
	case <-blocked.entered:
	case err := <-unlinked:
		t.Fatalf("unlink finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("unlink did not reach the core filesystem")
	}
	fixture.server.mu.Lock()
	mutations := fixture.server.mutationOps
	fixture.server.mu.Unlock()
	if mutations == 0 {
		t.Fatal("blocked core unlink was not counted as a mutation")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "unlink-progress"); err != nil {
		t.Fatalf("lookup while unlink is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "unlink-unrelated", 0)
	if err != nil {
		t.Fatalf("create_data while unlink is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close unrelated data while unlink is blocked: %v", err)
	}

	release()
	if err := waitUnlinkResult(t, unlinked, "unlink"); err != nil {
		t.Fatalf("unlink: %v", err)
	}
	if _, err := writer.Lookup(ctx, 1, "unlink-progress"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("unlinked name lookup: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestUnlinkQuiesceAdmission verifies that an admitted core unlink is pinned by
// the mutation counter, rejects a new unlink during the barrier, and does not
// block read-only namespace lookup.
func TestUnlinkQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockingUnlinkFixture(t, false)
	writer := fixture.dial("writer", nil)
	reader := fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	newUnlinkTarget(t, writer, "unlink-quiesce")

	unlinked := make(chan error, 1)
	go func() { unlinked <- writer.Unlink(ctx, 1, "unlink-quiesce", meta.UnlinkNonDirectory) }()
	select {
	case <-blocked.entered:
	case err := <-unlinked:
		t.Fatalf("unlink finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("unlink did not reach the core filesystem")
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
	if err := writer.Unlink(probeCtx, 1, "unlink-quiesce", meta.UnlinkNonDirectory); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("unlink during quiesce = %v, want EBUSY", err)
	}
	if _, err := reader.Lookup(probeCtx, 1, "unlink-quiesce"); err != nil {
		t.Fatalf("lookup during quiesce: %v", err)
	}
	select {
	case err := <-quiesceDone:
		t.Fatalf("quiesce completed while unlink was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	release()
	if err := waitUnlinkResult(t, unlinked, "unlink"); err != nil {
		t.Fatalf("unlink: %v", err)
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after unlink: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain unlink")
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestUnlinkCancellationRecovers proves that cancellation before the core
// commit releases the mutation pin without removing the entry, and that a later
// admitted unlink can retry the same name.
func TestUnlinkCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockingUnlinkFixture(t, false)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	newUnlinkTarget(t, writer, "unlink-cancel")

	unlinkCtx, cancelUnlink := context.WithTimeout(ctx, 300*time.Millisecond)
	unlinked := make(chan error, 1)
	go func() { unlinked <- writer.Unlink(unlinkCtx, 1, "unlink-cancel", meta.UnlinkNonDirectory) }()
	select {
	case <-blocked.entered:
	case err := <-unlinked:
		cancelUnlink()
		t.Fatalf("unlink finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		cancelUnlink()
		t.Fatal("unlink did not reach the core filesystem")
	}
	err := waitUnlinkResult(t, unlinked, "canceled unlink")
	cancelUnlink()
	if err == nil {
		t.Fatal("canceled unlink returned success")
	}
	// The client returns before the server consumes the cancel frame. Keep the
	// core commit blocked until the admitted unlink has unwound, so the
	// assertion below observes the cancellation instead of racing the release.
	canceled := waitMutationDrainedBounded(fixture.server, 5*time.Second)
	release()
	waitServerMutationsDrained(t, fixture.server)
	if !canceled {
		// The best-effort cancel frame was not consumed before the block was
		// released: the admitted unlink must still complete atomically.
		if _, err := writer.Lookup(ctx, 1, "unlink-cancel"); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("completed unlink left the name: %v", err)
		}
		return
	}
	if _, err := writer.Lookup(ctx, 1, "unlink-cancel"); err != nil {
		t.Fatalf("canceled unlink removed the entry: %v", err)
	}

	retryCtx, cancelRetry := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRetry()
	if err := writer.Unlink(retryCtx, 1, "unlink-cancel", meta.UnlinkNonDirectory); err != nil {
		t.Fatalf("retry unlink: %v", err)
	}
	if _, err := writer.Lookup(retryCtx, 1, "unlink-cancel"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("retried unlink left the name: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestUnlinkClosesIdleSharedFileOutsideStateLock installs a real core DataFile
// as a zero-reference cache entry and pauses its CloseLocal. Lookup and an
// independent create_data must proceed while unlink waits outside Server.mu, a
// second unlink of the retiring name must fail with EAGAIN, and only a
// successful close may drop the cache entry and the namespace name.
func TestUnlinkClosesIdleSharedFileOutsideStateLock(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	gate := &blockingCloseGate{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	inode := installIdleRemoveTarget(t, fixture, "unlink-idle-close", gate)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	unlinked := make(chan error, 1)
	go func() { unlinked <- writer.Unlink(ctx, 1, "unlink-idle-close", meta.UnlinkNonDirectory) }()
	select {
	case <-gate.entered:
	case err := <-unlinked:
		t.Fatalf("unlink finished before idle CloseLocal blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("unlink did not reach idle CloseLocal")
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
	if _, err := writer.Lookup(probeCtx, 1, "unlink-idle-close"); err != nil {
		t.Fatalf("lookup while idle CloseLocal is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "unlink-idle-probe", 0)
	if err != nil {
		t.Fatalf("create_data while idle CloseLocal is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close probe: %v", err)
	}
	if err := writer.Unlink(probeCtx, 1, "unlink-idle-close", meta.UnlinkNonDirectory); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("unlink of a retiring entry = %v, want EAGAIN", err)
	}

	release()
	if err := waitUnlinkResult(t, unlinked, "unlink with idle close"); err != nil {
		t.Fatalf("unlink with idle close: %v", err)
	}
	fixture.server.mu.Lock()
	_, cached := fixture.server.files[inode]
	fixture.server.mu.Unlock()
	if cached {
		t.Fatal("unlinked idle shared file remains cached")
	}
	if _, err := writer.Lookup(ctx, 1, "unlink-idle-close"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("unlinked idle name lookup: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestUnlinkIdleCloseFailureRetries keeps a failed idle close cached and does
// not remove the namespace entry. A later unlink retries CloseLocal and only
// then commits the entry removal.
func TestUnlinkIdleCloseFailureRetries(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	gate := &blockingCloseGate{
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		failures: 1,
	}
	inode := installIdleRemoveTarget(t, fixture, "unlink-idle-retry", gate)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := writer.Unlink(ctx, 1, "unlink-idle-retry", meta.UnlinkNonDirectory); !errors.Is(err, syscall.EIO) {
		t.Fatalf("first unlink with failing idle close = %v, want EIO", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	if _, err := writer.Lookup(ctx, 1, "unlink-idle-retry"); err != nil {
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
	if err := writer.Unlink(ctx, 1, "unlink-idle-retry", meta.UnlinkNonDirectory); err != nil {
		t.Fatalf("retry unlink: %v", err)
	}
	if _, err := writer.Lookup(ctx, 1, "unlink-idle-retry"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("retry left the namespace entry: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestUnlinkConditionalCASRevalidatesAtCommit pauses the real conditional
// namespace commit, moves the entry with another writer, and then releases the
// stale unlink. The final CAS must reject the old token even though the
// admission preflight matched it, and the moved entry must survive.
func TestUnlinkConditionalCASRevalidatesAtCommit(t *testing.T) {
	fixture, blocked := newBlockingUnlinkFixture(t, true)
	one := fixture.dial("writer", nil)
	two := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newUnlinkTarget(t, one, "unlink-cas")
	version, err := one.EntryVersion(ctx, 1, "unlink-cas")
	if err != nil {
		t.Fatal(err)
	}

	unlinked := make(chan error, 1)
	go func() { unlinked <- one.UnlinkEntryCAS(ctx, 1, "unlink-cas", meta.UnlinkAny, version) }()
	select {
	case <-blocked.entered:
	case err := <-unlinked:
		t.Fatalf("conditional unlink finished before the core CAS blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("conditional unlink did not reach the core CAS")
	}

	// The preflight already matched the old token; rename changes the dentry
	// version before the final transaction runs.
	if err := two.Rename(ctx, inode, 1, "unlink-cas-moved"); err != nil {
		t.Fatalf("rename during conditional unlink: %v", err)
	}
	release()
	err = waitUnlinkResult(t, unlinked, "conditional unlink")
	if !errors.Is(err, meta.ErrVersionConflict) && !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale conditional unlink = %v, want version conflict", err)
	}
	moved, err := two.Lookup(ctx, 1, "unlink-cas-moved")
	if err != nil || moved.Inode != inode {
		t.Fatalf("stale conditional unlink removed the moved entry: %+v err=%v", moved, err)
	}
	if _, err := two.Lookup(ctx, 1, "unlink-cas"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("old name after rename: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}
