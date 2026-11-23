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

// blockingRetainer decorates the real core filesystem and holds the first
// RetainInode after the reference exists but before the server can return it.
type blockingRetainer struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingRetainer) RetainInode(ctx context.Context, inode uint64) (core.InodeReference, error) {
	provider, ok := b.Access.(core.InodeRetainer)
	if !ok {
		return nil, syscall.ENOTSUP
	}
	reference, err := provider.RetainInode(ctx, inode)
	if err != nil {
		return nil, err
	}
	b.once.Do(func() { close(b.entered) })
	select {
	case <-b.release:
		return reference, nil
	case <-ctx.Done():
		_ = reference.Close(context.Background())
		return nil, ctx.Err()
	}
}

func newBlockingRetainFixture(t *testing.T) (*integrationFixture, *blockingRetainer) {
	t.Helper()
	var blocked *blockingRetainer
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		blocked = &blockingRetainer{
			Access:  config.FileSystem,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

type retainResult struct {
	reference core.InodeReference
	err       error
}

func waitServerQuiescing(t *testing.T, s *Server) {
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

// TestInodeRetainReleasesStateLock pauses a real core RetainInode and verifies
// that unrelated namespace work proceeds while the reference is being created.
func TestInodeRetainReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingRetainFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir, err := writer.Create(ctx, 1, "retain-target", meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}

	retainDone := make(chan retainResult, 1)
	go func() {
		reference, err := writer.RetainInode(ctx, dir.Inode)
		retainDone <- retainResult{reference, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-retainDone:
		t.Fatalf("inode retain finished before the core call blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("inode retain did not reach the core filesystem")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.CreateData(probeCtx, 1, "retain-progress", 0); err != nil {
		close(blocked.release)
		t.Fatalf("unrelated create while inode retain is blocked: %v", err)
	}
	if _, err := writer.Lookup(probeCtx, 1, "retain-target"); err != nil {
		close(blocked.release)
		t.Fatalf("unrelated lookup while inode retain is blocked: %v", err)
	}

	close(blocked.release)
	var result retainResult
	select {
	case result = <-retainDone:
	case <-time.After(5 * time.Second):
		t.Fatal("inode retain did not return")
	}
	if result.err != nil {
		t.Fatalf("inode retain: %v", result.err)
	}
	fixture.server.mu.Lock()
	published := len(fixture.server.references)
	fixture.server.mu.Unlock()
	if published != 1 {
		t.Fatalf("retained references = %d", published)
	}
	if err := result.reference.Close(ctx); err != nil {
		t.Fatalf("release retained inode: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	fixture.server.mu.Lock()
	published = len(fixture.server.references)
	fixture.server.mu.Unlock()
	if published != 0 {
		t.Fatalf("released references = %d", published)
	}
}

// TestInodeRetainRejectsQuiesce keeps new retains behind an installed capture
// barrier even though the core call no longer runs under Server.mu.
func TestInodeRetainRejectsQuiesce(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir, err := writer.Create(ctx, 1, "quiesced-retain", meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	finish, err := fixture.server.beginQuiesce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.RetainInode(ctx, dir.Inode); !errors.Is(err, syscall.EBUSY) {
		finish()
		t.Fatalf("inode retain during quiesce: %v", err)
	}
	finish()
	reference, err := writer.RetainInode(ctx, dir.Inode)
	if err != nil {
		t.Fatalf("inode retain after quiesce: %v", err)
	}
	if err := reference.Close(ctx); err != nil {
		t.Fatalf("release after quiesce: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	fixture.server.mu.Lock()
	published := len(fixture.server.references)
	fixture.server.mu.Unlock()
	if published != 0 {
		t.Fatalf("released references = %d", published)
	}
}

// TestInodeRetainDropsReferenceWhenQuiesceStarts forces the publish recheck:
// the retain finishes its core call, a capture barrier starts before it can
// publish, and the abandoned reference must be closed again. The unlinked
// inode proves the release: it survives only while the retained reference owns
// it and disappears once the abandoned reference is closed.
func TestInodeRetainDropsReferenceWhenQuiesceStarts(t *testing.T) {
	fixture, blocked := newBlockingRetainFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	file, err := writer.Create(ctx, 1, "retain-orphan", meta.KindFile, 0644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}

	retainDone := make(chan retainResult, 1)
	go func() {
		reference, err := writer.RetainInode(ctx, file.Inode)
		retainDone <- retainResult{reference, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-retainDone:
		t.Fatalf("inode retain finished before the core call blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("inode retain did not reach the core filesystem")
	}
	if err := writer.Unlink(ctx, 1, "retain-orphan", meta.UnlinkAny); err != nil {
		close(blocked.release)
		t.Fatalf("unlink retained inode: %v", err)
	}
	if info, err := writer.GetAttr(ctx, file.Inode); err != nil || info.Nlink != 0 {
		close(blocked.release)
		t.Fatalf("detached inode while retained: %+v %v", info, err)
	}

	quiesceDone := make(chan error, 1)
	go func() {
		finish, err := fixture.server.beginQuiesce(ctx)
		if err == nil {
			finish()
		}
		quiesceDone <- err
	}()
	waitServerQuiescing(t, fixture.server)
	close(blocked.release)

	var result retainResult
	select {
	case result = <-retainDone:
	case <-time.After(5 * time.Second):
		t.Fatal("inode retain did not return")
	}
	if !errors.Is(result.err, syscall.EBUSY) {
		t.Fatalf("inode retain published during quiesce: %v", result.err)
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after abandoned retain: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not complete")
	}
	if _, err := writer.GetAttr(ctx, file.Inode); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("abandoned reference kept the orphan: %v", err)
	}
	fixture.server.mu.Lock()
	published := len(fixture.server.references)
	ops := fixture.server.mutationOps
	fixture.server.mu.Unlock()
	if published != 0 {
		t.Fatalf("abandoned retain published %d references", published)
	}
	if ops != 0 {
		t.Fatalf("abandoned retain leaked its mutation pin: %d", ops)
	}
}
