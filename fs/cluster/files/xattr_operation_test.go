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

// blockingXattr decorates the real core filesystem and holds the first
// SetXattr after admission but before the metadata commit.
type blockingXattr struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingXattr) SetXattr(ctx context.Context, inode uint64, name string, value []byte, flags uint32) error {
	first := false
	b.once.Do(func() {
		first = true
		close(b.entered)
	})
	if first {
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.Access.SetXattr(ctx, inode, name, value, flags)
}

func newBlockingXattrFixture(t *testing.T) (*integrationFixture, *blockingXattr) {
	t.Helper()
	var blocked *blockingXattr
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		blocked = &blockingXattr{
			Access:  config.FileSystem,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

func newXattrTarget(t *testing.T, writer *Client, name string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entry, err := writer.Create(ctx, 1, name, meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return entry.Inode
}

// TestXattrMutationReleasesStateLock pauses a real SetXattr commit and
// verifies that unrelated namespace work proceeds while it runs.
func TestXattrMutationReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingXattrFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newXattrTarget(t, writer, "xattr-progress")

	setDone := make(chan error, 1)
	go func() {
		setDone <- writer.SetXattr(ctx, inode, "user.progress", []byte("value"), 0)
	}()
	select {
	case <-blocked.entered:
	case err := <-setDone:
		t.Fatalf("setxattr finished before the core call blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("setxattr did not reach the core filesystem")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.CreateData(probeCtx, 1, "xattr-data", 0); err != nil {
		close(blocked.release)
		t.Fatalf("create while setxattr is blocked: %v", err)
	}
	if err := writer.SetXattr(probeCtx, inode, "user.other", []byte("parallel"), 0); err != nil {
		close(blocked.release)
		t.Fatalf("other setxattr while one is blocked: %v", err)
	}
	if _, err := writer.Lookup(probeCtx, 1, "xattr-progress"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup while setxattr is blocked: %v", err)
	}
	if _, err := writer.GetXattr(probeCtx, inode, "user.other"); err != nil {
		close(blocked.release)
		t.Fatalf("xattr read while setxattr is blocked: %v", err)
	}

	close(blocked.release)
	select {
	case err := <-setDone:
		if err != nil {
			t.Fatalf("setxattr: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("setxattr did not return")
	}
	waitServerMutationsDrained(t, fixture.server)
	if got, err := writer.GetXattr(ctx, inode, "user.progress"); err != nil || string(got) != "value" {
		t.Fatalf("setxattr result: %q %v", got, err)
	}
}

// TestXattrMutationQuiesceAdmission verifies that an in-flight mutation is
// pinned and drained before a capture, while new mutations return EBUSY.
func TestXattrMutationQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockingXattrFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newXattrTarget(t, writer, "xattr-quiesce")

	setDone := make(chan error, 1)
	go func() {
		setDone <- writer.SetXattr(ctx, inode, "user.drained", []byte("value"), 0)
	}()
	select {
	case <-blocked.entered:
	case err := <-setDone:
		t.Fatalf("setxattr finished before the core call blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("setxattr did not reach the core filesystem")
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
	if err := writer.SetXattr(rejectedCtx, inode, "user.rejected", []byte("value"), 0); !errors.Is(err, syscall.EBUSY) {
		close(blocked.release)
		t.Fatalf("setxattr during quiesce: %v", err)
	}
	if err := writer.RemoveXattr(rejectedCtx, inode, "user.rejected"); !errors.Is(err, syscall.EBUSY) {
		close(blocked.release)
		t.Fatalf("removexattr during quiesce: %v", err)
	}
	select {
	case err := <-quiesceDone:
		close(blocked.release)
		t.Fatalf("quiesce completed while setxattr was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(blocked.release)
	select {
	case err := <-setDone:
		if err != nil {
			t.Fatalf("setxattr: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("setxattr did not return")
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after setxattr: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain the setxattr")
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestXattrMutationCancellationRecovers keeps the pinned failed attempt
// retryable: cancellation returns an error without consuming the mutation
// budget, and a later retry on the real core path commits and reads back.
func TestXattrMutationCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockingXattrFixture(t)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newXattrTarget(t, writer, "xattr-cancel")

	setCtx, cancelSet := context.WithCancel(ctx)
	setDone := make(chan error, 1)
	go func() {
		setDone <- writer.SetXattr(setCtx, inode, "user.cancel", []byte("value"), 0)
	}()
	select {
	case <-blocked.entered:
	case err := <-setDone:
		cancelSet()
		t.Fatalf("setxattr finished before the core call blocked: %v", err)
	case <-ctx.Done():
		cancelSet()
		t.Fatal("setxattr did not reach the core filesystem")
	}
	cancelSet()
	close(blocked.release)
	select {
	case err := <-setDone:
		if err == nil {
			t.Fatal("canceled setxattr returned success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled setxattr did not return")
	}
	waitServerMutationsDrained(t, fixture.server)

	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRetry()
	if err := writer.SetXattr(retryCtx, inode, "user.cancel", []byte("retried"), 0); err != nil {
		t.Fatalf("retry after cancellation: %v", err)
	}
	if got, err := writer.GetXattr(retryCtx, inode, "user.cancel"); err != nil || string(got) != "retried" {
		t.Fatalf("retried value: %q %v", got, err)
	}
	if err := writer.RemoveXattr(retryCtx, inode, "user.cancel"); err != nil {
		t.Fatalf("remove after retry: %v", err)
	}
	if _, err := writer.GetXattr(retryCtx, inode, "user.cancel"); !errors.Is(err, syscall.ENODATA) {
		t.Fatalf("removed value still visible: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
}
