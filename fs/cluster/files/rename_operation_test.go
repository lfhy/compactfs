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

// blockingRenameEntry decorates the real core filesystem. It pauses exactly one
// rename_entry commit after the server admission released Server.mu and before
// the namespace/Store/Authority transaction runs.
type blockingRenameEntry struct {
	core.Access
	versions core.VersionedPathAccess
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	cas      bool
}

func (b *blockingRenameEntry) pause(ctx context.Context) error {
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

func (b *blockingRenameEntry) RenameEntryFlags(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags meta.RenameFlags) error {
	if !b.cas {
		if err := b.pause(ctx); err != nil {
			return err
		}
	}
	return b.Access.RenameEntryFlags(ctx, parent, name, newParent, newName, flags)
}

func (b *blockingRenameEntry) EntryVersion(ctx context.Context, parent uint64, name string) (meta.EntryVersion, error) {
	return b.versions.EntryVersion(ctx, parent, name)
}

func (b *blockingRenameEntry) RenameEntryCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, target meta.EntryVersion) error {
	if b.cas {
		if err := b.pause(ctx); err != nil {
			return err
		}
	}
	return b.versions.RenameEntryCAS(ctx, parent, name, newParent, newName, source, target)
}

func (b *blockingRenameEntry) RenameEntryPathCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, target meta.EntryVersion, ancestry []meta.DentryVersion) error {
	return b.versions.RenameEntryPathCAS(ctx, parent, name, newParent, newName, source, target, ancestry)
}

func (b *blockingRenameEntry) UnlinkEntryCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion) error {
	return b.versions.UnlinkEntryCAS(ctx, parent, name, kind, expected)
}

func (b *blockingRenameEntry) UnlinkEntryPathCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion, ancestry []meta.DentryVersion) error {
	return b.versions.UnlinkEntryPathCAS(ctx, parent, name, kind, expected, ancestry)
}

func newBlockingRenameEntryFixture(t *testing.T, cas bool) (*integrationFixture, *blockingRenameEntry) {
	t.Helper()
	var blocked *blockingRenameEntry
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		versions, ok := config.FileSystem.(core.VersionedPathAccess)
		if !ok {
			t.Fatalf("fixture filesystem does not implement path versioning: %T", config.FileSystem)
		}
		blocked = &blockingRenameEntry{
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

func waitRenameResult(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

func newRenameTarget(t *testing.T, writer *Client, name string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entry, err := writer.Create(ctx, 1, name, meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return entry.Inode
}

// TestRenameEntryReleasesStateLock pauses the real core rename_entry commit and
// verifies that lookup and an independent create_data proceed while the
// namespace transaction runs outside Server.mu.
func TestRenameEntryReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingRenameEntryFixture(t, false)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newRenameTarget(t, writer, "rename-entry-source")

	renamed := make(chan error, 1)
	go func() { renamed <- writer.RenameEntry(ctx, 1, "rename-entry-source", 1, "rename-entry-dst") }()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		t.Fatalf("rename_entry finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("rename_entry did not reach the core filesystem")
	}
	fixture.server.mu.Lock()
	mutations := fixture.server.mutationOps
	fixture.server.mu.Unlock()
	if mutations == 0 {
		t.Fatal("blocked core rename_entry was not counted as a mutation")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "rename-entry-source"); err != nil {
		t.Fatalf("lookup while rename_entry is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "rename-entry-probe", 0)
	if err != nil {
		t.Fatalf("create_data while rename_entry is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close probe: %v", err)
	}

	release()
	if err := waitRenameResult(t, renamed, "rename_entry"); err != nil {
		t.Fatalf("rename_entry: %v", err)
	}
	moved, err := writer.Lookup(ctx, 1, "rename-entry-dst")
	if err != nil || moved.Inode != inode {
		t.Fatalf("moved entry: %+v err=%v", moved, err)
	}
	if _, err := writer.Lookup(ctx, 1, "rename-entry-source"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("old name after rename_entry: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameEntryQuiesceAdmission verifies that an admitted core rename_entry
// is pinned by the mutation counter, rejects a new rename during the barrier,
// and does not block read-only lookup.
func TestRenameEntryQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockingRenameEntryFixture(t, false)
	writer := fixture.dial("writer", nil)
	reader := fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	newRenameTarget(t, writer, "rename-entry-quiesce")
	newRenameTarget(t, writer, "rename-entry-other")

	renamed := make(chan error, 1)
	go func() { renamed <- writer.RenameEntry(ctx, 1, "rename-entry-quiesce", 1, "rename-entry-quiesce-dst") }()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		t.Fatalf("rename_entry finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("rename_entry did not reach the core filesystem")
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
	if err := writer.RenameEntry(probeCtx, 1, "rename-entry-other", 1, "rename-entry-other-dst"); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("rename_entry during quiesce = %v, want EBUSY", err)
	}
	if _, err := reader.Lookup(probeCtx, 1, "rename-entry-quiesce"); err != nil {
		t.Fatalf("lookup during quiesce: %v", err)
	}
	select {
	case err := <-quiesceDone:
		t.Fatalf("quiesce completed while rename_entry was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	release()
	if err := waitRenameResult(t, renamed, "rename_entry"); err != nil {
		t.Fatalf("rename_entry: %v", err)
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after rename_entry: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain rename_entry")
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestRenameEntryCancellationRecovers proves that cancellation before the core
// commit releases the mutation pin without moving the entry, and that a later
// admitted rename can retry the same names.
func TestRenameEntryCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockingRenameEntryFixture(t, false)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	newRenameTarget(t, writer, "rename-entry-cancel")

	renameCtx, cancelRename := context.WithTimeout(ctx, 300*time.Millisecond)
	renamed := make(chan error, 1)
	go func() {
		renamed <- writer.RenameEntry(renameCtx, 1, "rename-entry-cancel", 1, "rename-entry-cancel-dst")
	}()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		cancelRename()
		t.Fatalf("rename_entry finished before the core commit blocked: %v", err)
	case <-ctx.Done():
		cancelRename()
		t.Fatal("rename_entry did not reach the core filesystem")
	}
	err := waitRenameResult(t, renamed, "canceled rename_entry")
	cancelRename()
	if err == nil {
		t.Fatal("canceled rename_entry returned success")
	}
	// The client returns before the server consumes the cancel frame. Keep the
	// core commit blocked until the admitted rename has unwound, so the
	// assertion below observes the cancellation instead of racing the release.
	canceled := waitMutationDrainedBounded(fixture.server, 5*time.Second)
	release()
	waitServerMutationsDrained(t, fixture.server)
	if !canceled {
		// The best-effort cancel frame was not consumed before the block was
		// released: the admitted rename must still complete atomically.
		moved, err := writer.Lookup(ctx, 1, "rename-entry-cancel-dst")
		if err != nil {
			t.Fatalf("canceled rename lost the entry: %v", err)
		}
		if _, err := writer.Lookup(ctx, 1, "rename-entry-cancel"); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("completed rename left the old name: %v", err)
		}
		if moved.Inode == 0 {
			t.Fatal("completed rename published an empty inode")
		}
		return
	}
	if _, err := writer.Lookup(ctx, 1, "rename-entry-cancel"); err != nil {
		t.Fatalf("canceled rename_entry moved the entry: %v", err)
	}

	retryCtx, cancelRetry := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRetry()
	if err := writer.RenameEntry(retryCtx, 1, "rename-entry-cancel", 1, "rename-entry-cancel-dst"); err != nil {
		t.Fatalf("retry rename_entry: %v", err)
	}
	if _, err := writer.Lookup(retryCtx, 1, "rename-entry-cancel-dst"); err != nil {
		t.Fatalf("retried rename_entry did not move the entry: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameEntryClosesIdleDestinationOutsideStateLock installs a real core
// DataFile as the zero-reference replacement target and pauses its CloseLocal.
// Lookup and create_data must proceed while rename_entry waits outside Server.mu,
// the destination must be observably retiring, and only a successful close may
// drop the cache entry and publish the source at the destination name.
func TestRenameEntryClosesIdleDestinationOutsideStateLock(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	gate := &blockingCloseGate{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sourceInode := newRenameTarget(t, writer, "rename-entry-live")
	targetInode := installIdleRemoveTarget(t, fixture, "rename-entry-idle", gate)

	renamed := make(chan error, 1)
	go func() { renamed <- writer.RenameEntry(ctx, 1, "rename-entry-live", 1, "rename-entry-idle") }()
	select {
	case <-gate.entered:
	case err := <-renamed:
		t.Fatalf("rename_entry finished before idle CloseLocal blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("rename_entry did not reach idle CloseLocal")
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
	if _, err := writer.Lookup(probeCtx, 1, "rename-entry-idle"); err != nil {
		t.Fatalf("lookup while idle CloseLocal is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "rename-entry-idle-probe", 0)
	if err != nil {
		t.Fatalf("create_data while idle CloseLocal is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close probe: %v", err)
	}
	// A second rename into the same retiring destination must fail closed
	// instead of attaching to a DataFile whose close is in flight.
	newRenameTarget(t, writer, "rename-entry-other")
	if err := writer.RenameEntry(probeCtx, 1, "rename-entry-other", 1, "rename-entry-idle"); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("rename_entry into a retiring destination = %v, want EAGAIN", err)
	}

	release()
	if err := waitRenameResult(t, renamed, "rename_entry with idle close"); err != nil {
		t.Fatalf("rename_entry with idle close: %v", err)
	}
	fixture.server.mu.Lock()
	_, cached := fixture.server.files[targetInode]
	fixture.server.mu.Unlock()
	if cached {
		t.Fatal("replaced idle shared file remains cached")
	}
	moved, err := writer.Lookup(ctx, 1, "rename-entry-idle")
	if err != nil || moved.Inode != sourceInode {
		t.Fatalf("destination after replace: %+v err=%v", moved, err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameEntryIdleCloseFailureRetries keeps a failed destination close
// cached, leaves the namespace untouched, and lets a later rename retry.
func TestRenameEntryIdleCloseFailureRetries(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	gate := &blockingCloseGate{
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		failures: 1,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sourceInode := newRenameTarget(t, writer, "rename-entry-retry-source")
	targetInode := installIdleRemoveTarget(t, fixture, "rename-entry-retry-dst", gate)

	if err := writer.RenameEntry(ctx, 1, "rename-entry-retry-source", 1, "rename-entry-retry-dst"); !errors.Is(err, syscall.EIO) {
		t.Fatalf("rename_entry with failing idle close = %v, want EIO", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	if got, err := writer.Lookup(ctx, 1, "rename-entry-retry-dst"); err != nil || got.Inode != targetInode {
		t.Fatalf("failed close replaced the destination: %+v err=%v", got, err)
	}
	if got, err := writer.Lookup(ctx, 1, "rename-entry-retry-source"); err != nil || got.Inode != sourceInode {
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
	if err := writer.RenameEntry(ctx, 1, "rename-entry-retry-source", 1, "rename-entry-retry-dst"); err != nil {
		t.Fatalf("retry rename_entry: %v", err)
	}
	if got, err := writer.Lookup(ctx, 1, "rename-entry-retry-dst"); err != nil || got.Inode != sourceInode {
		t.Fatalf("retry destination: %+v err=%v", got, err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestRenameEntrySourceSyncOutsideStateLock pauses the source Sync. Lookup and
// create_data must proceed, and the source shared file must stay locked across
// the namespace commit so no direct write can flush a stale name afterwards.
func TestRenameEntrySourceSyncOutsideStateLock(t *testing.T) {
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newRenameTarget(t, writer, "rename-entry-sync")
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
	go func() { renamed <- writer.RenameEntry(ctx, 1, "rename-entry-sync", 1, "rename-entry-sync-dst") }()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		t.Fatalf("rename_entry finished before the source Sync blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("rename_entry did not reach the source Sync")
	}
	if shared.mu.TryLock() {
		shared.mu.Unlock()
		t.Fatal("source shared file was not locked across the rename commit")
	}
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "rename-entry-sync"); err != nil {
		t.Fatalf("lookup while the source Sync is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "rename-entry-sync-probe", 0)
	if err != nil {
		t.Fatalf("create_data while the source Sync is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		t.Fatalf("close probe: %v", err)
	}

	release()
	if err := waitRenameResult(t, renamed, "rename_entry with source Sync"); err != nil {
		t.Fatalf("rename_entry with source Sync: %v", err)
	}
	if got, err := writer.Lookup(ctx, 1, "rename-entry-sync-dst"); err != nil || got.Inode != inode {
		t.Fatalf("destination after synced rename: %+v err=%v", got, err)
	}
	// The installed shared file is a test-only cache entry; drop it before the
	// shared-state assertions so the fixture ends with no leftover owner.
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

// TestRenameEntryConditionalCASRevalidatesAtCommit pauses the real conditional
// commit, moves the source with another writer, and then releases the stale
// request. The final CAS must reject the old tokens even though both admission
// preflights matched.
func TestRenameEntryConditionalCASRevalidatesAtCommit(t *testing.T) {
	fixture, blocked := newBlockingRenameEntryFixture(t, true)
	one := fixture.dial("writer", nil)
	two := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(blocked.release) })
	defer release()
	inode := newRenameTarget(t, one, "rename-entry-cas-source")
	newRenameTarget(t, one, "rename-entry-cas-dst")
	source, err := one.EntryVersion(ctx, 1, "rename-entry-cas-source")
	if err != nil {
		t.Fatal(err)
	}
	target, err := one.EntryVersion(ctx, 1, "rename-entry-cas-dst")
	if err != nil {
		t.Fatal(err)
	}

	renamed := make(chan error, 1)
	go func() {
		renamed <- one.RenameEntryCAS(ctx, 1, "rename-entry-cas-source", 1, "rename-entry-cas-dst", source, target)
	}()
	select {
	case <-blocked.entered:
	case err := <-renamed:
		t.Fatalf("conditional rename_entry finished before the core CAS blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("conditional rename_entry did not reach the core CAS")
	}

	// The admission preflights matched; this rename changes the source dentry
	// version before the final transaction runs.
	if err := two.Rename(ctx, inode, 1, "rename-entry-cas-moved"); err != nil {
		t.Fatalf("rename during conditional rename_entry: %v", err)
	}
	release()
	err = waitRenameResult(t, renamed, "conditional rename_entry")
	if !errors.Is(err, meta.ErrVersionConflict) && !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale conditional rename_entry = %v, want version conflict", err)
	}
	moved, err := two.Lookup(ctx, 1, "rename-entry-cas-moved")
	if err != nil || moved.Inode != inode {
		t.Fatalf("stale conditional rename removed the moved entry: %+v err=%v", moved, err)
	}
	if _, err := two.Lookup(ctx, 1, "rename-entry-cas-dst"); err != nil {
		t.Fatalf("stale conditional rename disturbed the destination: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}
