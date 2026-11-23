package files

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

// blockGeometryTestSize is a valid sector-aligned volume size that stays
// chunk-less when CreateData only reserves the file length.
const blockGeometryTestSize = 4096

// blockingBlockGeometry decorates the real core filesystem and holds the first
// EnsureBlockGeometry after server admission but before the core call. The
// optional commitErr is returned once that first delegated call succeeds, which
// models a reply lost after the geometry record was accepted and synced.
type blockingBlockGeometry struct {
	core.Access
	entered   chan struct{}
	release   chan struct{}
	once      sync.Once
	commitErr error
}

func (b *blockingBlockGeometry) EnsureBlockGeometry(ctx context.Context, inode uint64, size int64, readOnly bool) error {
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
	err := b.Access.EnsureBlockGeometry(ctx, inode, size, readOnly)
	if first && b.commitErr != nil && err == nil {
		return b.commitErr
	}
	return err
}

func newBlockGeometryFixture(t *testing.T, commitErr error) (*integrationFixture, *blockingBlockGeometry) {
	t.Helper()
	var blocked *blockingBlockGeometry
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		blocked = &blockingBlockGeometry{
			Access:    config.FileSystem,
			entered:   make(chan struct{}),
			release:   make(chan struct{}),
			commitErr: commitErr,
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

// newBlockGeometryTarget creates a sparse, chunk-less volume file whose entry
// size matches the geometry that EnsureBlockGeometry will record.
func newBlockGeometryTarget(t *testing.T, writer *Client, name string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	file, err := writer.CreateData(ctx, 1, name, blockGeometryTestSize)
	if err != nil {
		t.Fatal(err)
	}
	inode := file.Inode()
	if err := file.Close(ctx); err != nil {
		t.Fatalf("close geometry target: %v", err)
	}
	return inode
}

// TestBlockGeometryReleasesStateLock pauses a real geometry validation and
// verifies that unrelated namespace work proceeds while the core call and its
// trailing SyncMetadata run.
func TestBlockGeometryReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockGeometryFixture(t, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newBlockGeometryTarget(t, writer, "geometry-progress")

	geometryDone := make(chan error, 1)
	go func() {
		geometryDone <- writer.EnsureBlockGeometry(ctx, inode, blockGeometryTestSize, false)
	}()
	select {
	case <-blocked.entered:
	case err := <-geometryDone:
		t.Fatalf("block.geometry finished before the core call blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("block.geometry did not reach the core filesystem")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "geometry-progress"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup while block.geometry is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "geometry-unrelated", 0)
	if err != nil {
		close(blocked.release)
		t.Fatalf("create_data while block.geometry is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		close(blocked.release)
		t.Fatalf("close unrelated data while block.geometry is blocked: %v", err)
	}

	close(blocked.release)
	select {
	case err := <-geometryDone:
		if err != nil {
			t.Fatalf("block.geometry: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("block.geometry did not return")
	}
	waitServerMutationsDrained(t, fixture.server)
	if err := writer.EnsureBlockGeometry(ctx, inode, blockGeometryTestSize, true); err != nil {
		t.Fatalf("geometry read-back: %v", err)
	}
}

// TestBlockGeometryQuiesceAdmission verifies that an in-flight writable
// geometry check is pinned and drained before a capture, that new writable
// requests return EBUSY, and that the documented read-only barrier exemption
// remains reachable.
func TestBlockGeometryQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockGeometryFixture(t, nil)
	writer := fixture.dial("writer", nil)
	reader := fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newBlockGeometryTarget(t, writer, "geometry-quiesce")
	// Establish the record on the real core before the barrier. The read-only
	// probe below then only has to validate it.
	if err := fixture.storage.EnsureBlockGeometry(ctx, inode, blockGeometryTestSize, false); err != nil {
		t.Fatalf("seed geometry: %v", err)
	}

	geometryDone := make(chan error, 1)
	go func() {
		geometryDone <- writer.EnsureBlockGeometry(ctx, inode, blockGeometryTestSize, false)
	}()
	select {
	case <-blocked.entered:
	case err := <-geometryDone:
		t.Fatalf("block.geometry finished before the core call blocked: %v", err)
	case <-ctx.Done():
		t.Fatal("block.geometry did not reach the core filesystem")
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
	if err := writer.EnsureBlockGeometry(rejectedCtx, inode, blockGeometryTestSize, false); !errors.Is(err, syscall.EBUSY) {
		close(blocked.release)
		t.Fatalf("writable block.geometry during quiesce: %v", err)
	}
	readCtx, cancelRead := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelRead()
	if err := reader.EnsureBlockGeometry(readCtx, inode, blockGeometryTestSize, true); err != nil {
		close(blocked.release)
		t.Fatalf("read-only block.geometry during quiesce: %v", err)
	}

	select {
	case err := <-quiesceDone:
		close(blocked.release)
		t.Fatalf("quiesce completed while block.geometry was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(blocked.release)
	select {
	case err := <-geometryDone:
		if err != nil {
			t.Fatalf("block.geometry: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("block.geometry did not return")
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after block.geometry: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain block.geometry")
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestBlockGeometryCancellationRecovers keeps the pinned failed attempt
// retryable: cancellation returns an error without consuming the mutation
// budget, and a later retry on the real core path validates and commits.
func TestBlockGeometryCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockGeometryFixture(t, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newBlockGeometryTarget(t, writer, "geometry-cancel")

	geometryCtx, cancelGeometry := context.WithCancel(ctx)
	geometryDone := make(chan error, 1)
	go func() {
		geometryDone <- writer.EnsureBlockGeometry(geometryCtx, inode, blockGeometryTestSize, false)
	}()
	select {
	case <-blocked.entered:
	case err := <-geometryDone:
		cancelGeometry()
		t.Fatalf("block.geometry finished before the core call blocked: %v", err)
	case <-ctx.Done():
		cancelGeometry()
		t.Fatal("block.geometry did not reach the core filesystem")
	}
	cancelGeometry()
	close(blocked.release)
	select {
	case err := <-geometryDone:
		if err == nil {
			t.Fatal("canceled block.geometry returned success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled block.geometry did not return")
	}
	waitServerMutationsDrained(t, fixture.server)

	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRetry()
	if err := writer.EnsureBlockGeometry(retryCtx, inode, blockGeometryTestSize, false); err != nil {
		t.Fatalf("retry after cancellation: %v", err)
	}
	if err := writer.EnsureBlockGeometry(retryCtx, inode, blockGeometryTestSize, true); err != nil {
		t.Fatalf("geometry read-back after retry: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestBlockGeometryRetryAfterAcceptedFailure covers the durable-update-before-
// error case: the first call's core commit succeeded but its reply failed, so a
// retry must validate the existing record instead of creating a second one.
func TestBlockGeometryRetryAfterAcceptedFailure(t *testing.T) {
	syncErr := errors.New("injected metadata sync failure after geometry commit")
	fixture, blocked := newBlockGeometryFixture(t, syncErr)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newBlockGeometryTarget(t, writer, "geometry-lost-reply")

	geometryDone := make(chan error, 1)
	go func() {
		geometryDone <- writer.EnsureBlockGeometry(ctx, inode, blockGeometryTestSize, false)
	}()
	select {
	case <-blocked.entered:
	case err := <-geometryDone:
		close(blocked.release)
		t.Fatalf("block.geometry finished before the core call blocked: %v", err)
	case <-ctx.Done():
		close(blocked.release)
		t.Fatal("block.geometry did not reach the core filesystem")
	}
	close(blocked.release)
	select {
	case err := <-geometryDone:
		if err == nil {
			t.Fatal("block.geometry returned success after the injected failure")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("block.geometry did not return")
	}
	waitServerMutationsDrained(t, fixture.server)

	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRetry()
	// A read-only check proves the first attempt's record was really accepted:
	// without a record this path fails instead of creating one.
	if err := writer.EnsureBlockGeometry(retryCtx, inode, blockGeometryTestSize, true); err != nil {
		t.Fatalf("accepted geometry read-back: %v", err)
	}
	if err := writer.EnsureBlockGeometry(retryCtx, inode, blockGeometryTestSize, false); err != nil {
		t.Fatalf("retry after accepted failure: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
}
