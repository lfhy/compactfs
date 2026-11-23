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

// blockingCreator decorates the real core filesystem and holds the first
// Create after admission but before the metadata commit.
type blockingCreator struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingCreator) Create(ctx context.Context, parent uint64, name string, kind meta.Kind, mode, uid, gid uint32) (meta.Entry, error) {
	first := false
	b.once.Do(func() {
		first = true
		close(b.entered)
	})
	if first {
		select {
		case <-b.release:
		case <-ctx.Done():
			return meta.Entry{}, ctx.Err()
		}
	}
	return b.Access.Create(ctx, parent, name, kind, mode, uid, gid)
}

func newBlockingCreateFixture(t *testing.T) (*integrationFixture, *blockingCreator) {
	t.Helper()
	var blocked *blockingCreator
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		blocked = &blockingCreator{
			Access:  config.FileSystem,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

func waitNamespaceQuiescing(t *testing.T, s *Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.mu.Lock()
		quiescing := s.quiescing
		s.mu.Unlock()
		if quiescing {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("quiesce barrier was never installed")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestNamespaceCreateReleasesStateLock pauses a real metadata create and
// verifies that other namespace work proceeds while the entry is committing.
func TestNamespaceCreateReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingCreateFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	type createResult struct {
		entry meta.Entry
		err   error
	}
	createDone := make(chan createResult, 1)
	go func() {
		entry, err := writer.Create(ctx, 1, "blocked-create", meta.KindFile, 0644, 0, 0)
		createDone <- createResult{entry, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-createDone:
		t.Fatalf("create finished before the metadata commit blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("create did not reach the core filesystem")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.CreateData(probeCtx, 1, "probe-data", 0); err != nil {
		close(blocked.release)
		t.Fatalf("data file while create is blocked: %v", err)
	}
	if _, err := writer.Symlink(probeCtx, 1, "probe-link", "probe-data", 0, 0); err != nil {
		close(blocked.release)
		t.Fatalf("symlink while create is blocked: %v", err)
	}
	if _, err := writer.Lookup(probeCtx, 1, "probe-data"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup while create is blocked: %v", err)
	}

	close(blocked.release)
	var result createResult
	select {
	case result = <-createDone:
	case <-time.After(5 * time.Second):
		t.Fatal("create did not return")
	}
	if result.err != nil {
		t.Fatalf("create: %v", result.err)
	}
	if result.entry.Name != "blocked-create" || result.entry.Kind != meta.KindFile {
		t.Fatalf("created entry: %+v", result.entry)
	}
	if _, err := writer.Lookup(ctx, 1, "blocked-create"); err != nil {
		t.Fatalf("created entry is missing: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestNamespaceCreateDrainsBeforeQuiesce verifies that an in-flight create is
// pinned as a mutation, so a capture barrier waits for its commit; new creates
// are rejected while the barrier is installed.
func TestNamespaceCreateDrainsBeforeQuiesce(t *testing.T) {
	fixture, blocked := newBlockingCreateFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	createDone := make(chan error, 1)
	go func() {
		_, err := writer.Create(ctx, 1, "draining-create", meta.KindFile, 0644, 0, 0)
		createDone <- err
	}()
	select {
	case <-blocked.entered:
	case err := <-createDone:
		t.Fatalf("create finished before the metadata commit blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("create did not reach the core filesystem")
	}

	quiesceDone := make(chan error, 1)
	go func() {
		finish, err := fixture.server.beginQuiesce(ctx)
		if err == nil {
			finish()
		}
		quiesceDone <- err
	}()
	waitNamespaceQuiescing(t, fixture.server)
	rejectedCtx, cancelRejected := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelRejected()
	if _, err := writer.Create(rejectedCtx, 1, "rejected-create", meta.KindFile, 0644, 0, 0); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("create during quiesce: %v", err)
	}
	select {
	case err := <-quiesceDone:
		close(blocked.release)
		t.Fatalf("quiesce completed while create was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(blocked.release)
	select {
	case err := <-createDone:
		if err != nil {
			t.Fatalf("create: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("create did not return")
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after create: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain the create")
	}
	if _, err := writer.Lookup(ctx, 1, "draining-create"); err != nil {
		t.Fatalf("created entry is missing: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestSymlinkAndDeviceCreatePaths keeps the moved methods working through the
// real Local namespace.
func TestSymlinkAndDeviceCreatePaths(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entry, err := writer.Symlink(ctx, 1, "target-link", "somewhere", 7, 8)
	if err != nil {
		t.Fatal(err)
	}
	if entry.Kind != meta.KindSymlink || entry.UID != 7 || entry.GID != 8 {
		t.Fatalf("symlink entry: %+v", entry)
	}
	target, err := writer.Readlink(ctx, entry.Inode)
	if err != nil || target != "somewhere" {
		t.Fatalf("readlink: %q %v", target, err)
	}
	if _, err := writer.call(ctx, "mknod", request{Parent: 1, Name: "node", Kind: meta.KindCharDevice, Mode: 0600, Rdev: 0x103}); err != nil {
		t.Fatalf("mknod: %v", err)
	}
	if _, err := writer.Lookup(ctx, 1, "node"); err != nil {
		t.Fatalf("mknod entry: %v", err)
	}
}
