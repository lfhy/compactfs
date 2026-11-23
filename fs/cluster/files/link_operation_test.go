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

// blockingLink decorates the real core filesystem and holds the first Link
// after server admission but before the metadata commit.
type blockingLink struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingLink) Link(ctx context.Context, inode, parent uint64, name string) (meta.Entry, error) {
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
		// The RPC client can abandon a call before the server observes the
		// same deadline; recheck so a released, already-expired request cannot
		// commit the link and turn a retry into EEXIST.
		if err := ctx.Err(); err != nil {
			return meta.Entry{}, err
		}
	}
	return b.Access.Link(ctx, inode, parent, name)
}

func newBlockingLinkFixture(t *testing.T) (*integrationFixture, *blockingLink) {
	t.Helper()
	var blocked *blockingLink
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		blocked = &blockingLink{
			Access:  config.FileSystem,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

func newLinkTarget(t *testing.T, writer *Client, name string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entry, err := writer.Create(ctx, 1, name, meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return entry.Inode
}

type linkResult struct {
	entry meta.Entry
	err   error
}

// TestLinkReleasesStateLock pauses a real link commit and verifies that
// unrelated namespace work proceeds while the metadata transaction runs.
func TestLinkReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingLinkFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newLinkTarget(t, writer, "link-progress")

	linkDone := make(chan linkResult, 1)
	go func() {
		entry, err := writer.Link(ctx, inode, 1, "link-alias")
		linkDone <- linkResult{entry, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-linkDone:
		t.Fatalf("link finished before the metadata commit blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("link did not reach the core filesystem")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "link-progress"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup while link is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "link-unrelated", 0)
	if err != nil {
		close(blocked.release)
		t.Fatalf("create_data while link is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		close(blocked.release)
		t.Fatalf("close unrelated data while link is blocked: %v", err)
	}

	close(blocked.release)
	select {
	case result := <-linkDone:
		if result.err != nil {
			t.Fatalf("link: %v", result.err)
		}
		if result.entry.Inode != inode || result.entry.Nlink != 2 || result.entry.Name != "link-alias" {
			t.Fatalf("link reply = inode %d nlink %d name %q", result.entry.Inode, result.entry.Nlink, result.entry.Name)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("link did not return")
	}
	waitServerMutationsDrained(t, fixture.server)
	if entry, err := writer.Lookup(ctx, 1, "link-alias"); err != nil || entry.Inode != inode || entry.Nlink != 2 {
		t.Fatalf("linked name: %+v %v", entry, err)
	}
}

// TestLinkQuiesceAdmission verifies that an in-flight link is pinned and
// drained before a capture, that new links return EBUSY, and that read-only
// namespace lookups continue.
func TestLinkQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockingLinkFixture(t)
	writer := fixture.dial("writer", nil)
	reader := fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newLinkTarget(t, writer, "link-quiesce")

	linkDone := make(chan linkResult, 1)
	go func() {
		entry, err := writer.Link(ctx, inode, 1, "link-drained")
		linkDone <- linkResult{entry, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-linkDone:
		t.Fatalf("link finished before the metadata commit blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("link did not reach the core filesystem")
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

	rejectedCtx, cancelRejected := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelRejected()
	if _, err := writer.Link(rejectedCtx, inode, 1, "link-rejected"); !errors.Is(err, syscall.EBUSY) {
		close(blocked.release)
		t.Fatalf("link during quiesce: %v", err)
	}
	if _, err := reader.Lookup(rejectedCtx, 1, "link-quiesce"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup during quiesce: %v", err)
	}

	select {
	case err := <-quiesceDone:
		close(blocked.release)
		t.Fatalf("quiesce completed while link was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(blocked.release)
	select {
	case result := <-linkDone:
		if result.err != nil {
			t.Fatalf("link: %v", result.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("link did not return")
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after link: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain the link")
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestLinkCancellationRecovers keeps the pinned failed attempt retryable: the
// request deadline cancels the server-side handler while it is still blocked,
// the error consumes no mutation budget, and a later retry on the real core
// path commits the new name.
func TestLinkCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockingLinkFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newLinkTarget(t, writer, "link-cancel")

	linkCtx, cancelLink := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelLink()
	linkDone := make(chan linkResult, 1)
	go func() {
		entry, err := writer.Link(linkCtx, inode, 1, "link-cancel-alias")
		linkDone <- linkResult{entry, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-linkDone:
		t.Fatalf("link finished before the metadata commit blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("link did not reach the core filesystem")
	}
	select {
	case result := <-linkDone:
		if result.err == nil {
			t.Fatal("expired link returned success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("expired link did not return")
	}
	// Keep the core gate shut until the server-side deadline has canceled the
	// handler. Releasing it first would race the two deadline timers and could
	// let the commit run, which is a legitimate unknown outcome but not the
	// no-commit retry path this test asserts. The deferred close only unblocks
	// cleanup if an assertion above already failed.
	defer close(blocked.release)
	waitServerMutationsDrained(t, fixture.server)

	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRetry()
	entry, err := writer.Link(retryCtx, inode, 1, "link-cancel-alias")
	if err != nil {
		t.Fatalf("retry after cancellation: %v", err)
	}
	if entry.Nlink != 2 {
		t.Fatalf("nlink after retry = %d", entry.Nlink)
	}
	if got, err := writer.Lookup(retryCtx, 1, "link-cancel-alias"); err != nil || got.Inode != inode {
		t.Fatalf("retried name: %+v %v", got, err)
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestDirectLeaseBlocksLink preserves the active direct-lease probe: a second
// client cannot add a name while a direct write owns the inode, and the link
// succeeds once that handle (and its lease) closes.
func TestDirectLeaseBlocksLink(t *testing.T) {
	fixture := newDirectFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	data, err := fixture.client.CreateData(ctx, 1, "lease-link", 0)
	if err != nil {
		t.Fatal(err)
	}
	file := data.(*File)
	if _, err := file.call(ctx, "direct.begin", request{Offset: 0, Size: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.peer.Link(ctx, file.Inode(), 1, "lease-alias"); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("link escaped write lease: %v", err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	entry, err := fixture.peer.Link(ctx, file.Inode(), 1, "lease-alias")
	if err != nil {
		t.Fatalf("link after lease release: %v", err)
	}
	if entry.Nlink != 2 {
		t.Fatalf("nlink after lease release = %d", entry.Nlink)
	}
}
