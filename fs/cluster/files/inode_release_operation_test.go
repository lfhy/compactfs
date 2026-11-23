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

func TestInodeReleaseUnknownHandleDoesNotCreateSession(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := call(ctx, writer.rpc, "inode.release", request{Session: "never-seen", Handle: "missing"})
	if !errors.Is(err, syscall.EBADF) {
		t.Fatalf("unknown inode release: %v", err)
	}
	fixture.server.mu.Lock()
	_, exists := fixture.server.sessions["never-seen"]
	fixture.server.mu.Unlock()
	if exists {
		t.Fatal("failed inode release created a session")
	}
}

// blockingInodeReference holds the first Close until the test releases it. The
// first attempt then returns firstErr (or performs the real close when it is
// nil); later calls always reach the real core reference.
type blockingInodeReference struct {
	core.InodeReference
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	firstErr error
}

func (r *blockingInodeReference) Close(ctx context.Context) error {
	first := false
	r.once.Do(func() {
		first = true
		close(r.entered)
	})
	if first {
		select {
		case <-r.release:
			if r.firstErr != nil {
				return r.firstErr
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return r.InodeReference.Close(ctx)
}

// blockServerReference replaces the server-side reference for a retained inode
// handle with a blocking wrapper and returns the release trigger.
func blockServerReference(t *testing.T, s *Server, local *inodeReference, firstErr error) (*blockingInodeReference, func()) {
	t.Helper()
	s.mu.Lock()
	remote, ok := s.references[local.id]
	if !ok {
		s.mu.Unlock()
		t.Fatal("retained inode reference is missing")
	}
	blocked := &blockingInodeReference{
		InodeReference: remote.reference,
		entered:        make(chan struct{}),
		release:        make(chan struct{}),
		firstErr:       firstErr,
	}
	remote.reference = blocked
	s.references[local.id] = remote
	s.mu.Unlock()
	var once sync.Once
	return blocked, func() { once.Do(func() { close(blocked.release) }) }
}

func waitServerMutationsDrained(t *testing.T, s *Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.mu.Lock()
		ops := s.mutationOps
		s.mu.Unlock()
		if ops == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("server retained %d in-flight mutations", ops)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitMutationDrainedBounded waits up to timeout for all admitted mutations to
// finish. RPC cancellation is delivered as an asynchronous cancel frame, so a
// test that blocks the core commit must wait for that frame to be consumed
// before releasing the block; otherwise the admitted request may still commit
// after the client already observed the cancellation.
func waitMutationDrainedBounded(s *Server, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		s.mu.Lock()
		ops := s.mutationOps
		s.mu.Unlock()
		if ops == 0 {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

func retainDirectory(t *testing.T, writer *Client, name string) (core.InodeReference, *inodeReference) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir, err := writer.Create(ctx, 1, name, meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	reference, err := writer.RetainInode(ctx, dir.Inode)
	if err != nil {
		t.Fatal(err)
	}
	return reference, reference.(*inodeReference)
}

// TestInodeReleaseReleasesStateLockAndCancels pauses a real retained inode
// reference and verifies that unrelated namespace work proceeds. The failed
// attempt must keep the reference retryable and a later release must remove it.
func TestInodeReleaseReleasesStateLockAndCancels(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	reference, local := retainDirectory(t, writer, "retained-dir")
	blocked, release := blockServerReference(t, fixture.server, local, syscall.EIO)
	defer release()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	closeCtx, cancelClose := context.WithCancel(ctx)
	closeDone := make(chan error, 1)
	go func() { closeDone <- reference.Close(closeCtx) }()
	select {
	case <-blocked.entered:
	case err := <-closeDone:
		cancelClose()
		t.Fatalf("inode release finished before the reference blocked: %v", err)
	case <-ctx.Done():
		cancelClose()
		t.Fatal("inode release did not reach the retained reference")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.CreateData(probeCtx, 1, "release-progress", 0); err != nil {
		cancelClose()
		t.Fatalf("unrelated create while inode release is blocked: %v", err)
	}
	if _, err := writer.Lookup(probeCtx, 1, "retained-dir"); err != nil {
		cancelClose()
		t.Fatalf("unrelated lookup while inode release is blocked: %v", err)
	}
	cancelClose()
	select {
	case err := <-closeDone:
		if err == nil {
			t.Fatal("canceled inode release returned success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled inode release did not return")
	}
	// The WebSocket cancel frame is advisory, so the server either observed the
	// cancellation or still owns the blocked reference. Either way the first
	// attempt must fail and keep the reference; wait for its mutation pin to
	// drain before retrying so the two attempts never overlap.
	release()
	waitServerMutationsDrained(t, fixture.server)
	fixture.server.mu.Lock()
	_, present := fixture.server.references[local.id]
	_, sessionOK := fixture.server.sessions[local.client.session]
	fixture.server.mu.Unlock()
	if !present {
		t.Fatal("failed inode release dropped its reference")
	}
	if !sessionOK {
		t.Fatal("failed inode release dropped its session")
	}

	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRetry()
	if err := reference.Close(retryCtx); err != nil {
		t.Fatalf("retry inode release: %v", err)
	}
	fixture.server.mu.Lock()
	_, present = fixture.server.references[local.id]
	ops := fixture.server.mutationOps
	fixture.server.mu.Unlock()
	if present {
		t.Fatal("successful inode release retained its reference")
	}
	if ops != 0 {
		t.Fatalf("successful inode release leaked its mutation pin: %d", ops)
	}
}

// TestInodeReleaseDrainsBeforeQuiesce verifies that a release already running
// core work outside Server.mu is counted as a mutation, so a capture barrier
// cannot complete while the reference close is still in flight.
func TestInodeReleaseDrainsBeforeQuiesce(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	reference, local := retainDirectory(t, writer, "drained-dir")
	blocked, release := blockServerReference(t, fixture.server, local, nil)
	defer release()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	closeDone := make(chan error, 1)
	go func() { closeDone <- reference.Close(ctx) }()
	select {
	case <-blocked.entered:
	case err := <-closeDone:
		t.Fatalf("inode release finished before the reference blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("inode release did not reach the retained reference")
	}

	quiesceDone := make(chan error, 1)
	go func() {
		finish, err := fixture.server.beginQuiesce(ctx)
		if err == nil {
			finish()
		}
		quiesceDone <- err
	}()
	select {
	case err := <-quiesceDone:
		t.Fatalf("quiesce completed while inode release was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after inode release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain the inode release")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("inode release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("inode release did not finish")
	}
	fixture.server.mu.Lock()
	_, present := fixture.server.references[local.id]
	fixture.server.mu.Unlock()
	if present {
		t.Fatal("successful inode release retained its reference")
	}
}

// TestInodeReleaseRejectsQuiesce keeps new releases behind an installed
// capture barrier even though the core close no longer runs under Server.mu.
func TestInodeReleaseRejectsQuiesce(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	reference, local := retainDirectory(t, writer, "quiesced-dir")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	finish, err := fixture.server.beginQuiesce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = writer.call(ctx, "inode.release", request{Handle: local.id})
	if !errors.Is(err, syscall.EBUSY) {
		finish()
		t.Fatalf("inode release during quiesce: %v", err)
	}
	finish()
	if err := reference.Close(ctx); err != nil {
		t.Fatalf("inode release after quiesce: %v", err)
	}
	fixture.server.mu.Lock()
	_, present := fixture.server.references[local.id]
	fixture.server.mu.Unlock()
	if present {
		t.Fatal("inode release after quiesce retained its reference")
	}
}
