package files

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
)

type blockingReadFile struct {
	core.DataFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func TestPlanCapacityIncludesPendingCredentialIssue(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	peer := fixture.dial("writer", nil)
	ctx := context.Background()
	first, err := writer.CreateData(ctx, 1, "pending-plan", 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := peer.CreateData(ctx, 1, "second-plan", 0)
	if err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var unblock sync.Once
	unblockSigner := func() { unblock.Do(func() { close(release) }) }
	defer unblockSigner()
	authority := fixture.server.cfg.Authority
	fixture.server.mu.Lock()
	fixture.server.cfg.MaxPlans = 1
	fixture.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return authority.Issue(principal, grant)
		case <-ctx.Done():
			return cluster.Credentials{}, ctx.Err()
		}
	}
	fixture.server.mu.Unlock()

	firstDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 1)
		_, err := first.ReadAt(ctx, buf, 0)
		firstDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first plan did not enter credential signing")
	}

	q := request{Offset: 0, Size: 1, Hash: chunk.Hash([]byte("x"))}
	if _, err := second.(*File).call(ctx, "write.plan", q); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("pending plan did not consume MaxPlans slot: %v", err)
	}
	unblockSigner()
	select {
	case err := <-firstDone:
		if err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("first read: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first plan did not finish after signing resumed")
	}
	if _, err := second.(*File).call(ctx, "write.plan", q); err != nil {
		t.Fatalf("completed plan did not release capacity: %v", err)
	}
	fixture.server.mu.Lock()
	pending, published := fixture.server.pendingPlans.Load(), len(fixture.server.plans)
	fixture.server.mu.Unlock()
	if pending != 0 || published != 1 {
		t.Fatalf("plan accounting pending=%d published=%d", pending, published)
	}
}

func TestWritePlanRechecksLeaseAfterCredentialIssue(t *testing.T) {
	f := newDirectFixture(t, false)
	ctx := context.Background()
	data, err := f.client.CreateData(ctx, 1, "plan-lease-race", 0)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := f.peer.OpenData(ctx, data.Inode())
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	authority := f.server.cfg.Authority
	f.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		if grant.Operation == "file.write" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return cluster.Credentials{}, ctx.Err()
			}
		}
		return authority.Issue(principal, grant)
	}

	planDone := make(chan error, 1)
	go func() {
		_, err := data.(*File).call(ctx, "write.plan", request{Offset: 0, Size: 1, Hash: chunk.Hash([]byte("x"))})
		planDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("write plan did not enter credential signing")
	}

	beginCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	lease, err := peer.(*File).call(beginCtx, "direct.begin", request{Offset: 0, Size: 1})
	if err != nil {
		t.Fatalf("direct begin serialized behind signing: %v", err)
	}
	unblock()
	select {
	case err := <-planDone:
		if !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("write plan escaped newly acquired lease: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write plan did not finish after signing resumed")
	}
	if _, err := peer.(*File).call(ctx, "direct.abort", request{Lease: lease.Direct.ID}); err != nil {
		t.Fatalf("abort direct lease: %v", err)
	}
	f.server.mu.Lock()
	pending, plans := f.server.pendingPlans.Load(), len(f.server.plans)
	f.server.mu.Unlock()
	if pending != 0 || plans != 0 {
		t.Fatalf("rejected plan retained pending=%d plans=%d", pending, plans)
	}
}

func (f *blockingReadFile) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.DataFile.ReadAt(ctx, p, off)
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestBlockedReadPlanDoesNotHoldServerState(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx := context.Background()
	first, err := writer.CreateData(ctx, 1, "blocked-read", 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := writer.CreateData(ctx, 1, "independent-read", 0)
	if err != nil {
		t.Fatal(err)
	}
	blocked := &blockingReadFile{entered: make(chan struct{}), release: make(chan struct{})}
	fixture.server.mu.Lock()
	shared := fixture.server.files[first.Inode()]
	blocked.DataFile = shared.file
	shared.file = blocked
	fixture.server.mu.Unlock()
	var release sync.Once
	unblock := func() { release.Do(func() { close(blocked.release) }) }
	defer unblock()

	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 1)
		_, err := first.ReadAt(ctx, buf, 0)
		if errors.Is(err, io.EOF) {
			err = nil
		}
		readDone <- err
	}()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("read plan did not enter the blocked core read")
	}

	independentCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := second.Truncate(independentCtx, 1); err != nil {
		t.Fatalf("independent file operation serialized behind blocked read plan: %v", err)
	}

	unblock()
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("blocked read: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocked read plan did not finish after release")
	}
}

func TestCanceledReadPlanStopsWaitingForFileLock(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx := context.Background()
	file, err := writer.CreateData(ctx, 1, "canceled-read", 0)
	if err != nil {
		t.Fatal(err)
	}
	blocked := &blockingReadFile{entered: make(chan struct{}), release: make(chan struct{})}
	fixture.server.mu.Lock()
	shared := fixture.server.files[file.Inode()]
	blocked.DataFile = shared.file
	shared.file = blocked
	fixture.server.mu.Unlock()
	var release sync.Once
	unblock := func() { release.Do(func() { close(blocked.release) }) }
	defer unblock()

	firstDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 1)
		_, err := file.ReadAt(ctx, buf, 0)
		firstDone <- err
	}()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first read plan did not enter the blocked core read")
	}

	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	buf := make([]byte, 1)
	if _, err := file.ReadAt(waitCtx, buf, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled read-plan waiter returned %v", err)
	}

	unblock()
	select {
	case err := <-firstDone:
		if err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("first read: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first read did not finish after release")
	}
}

func TestReadPlanRechecksSessionAfterCredentialIssue(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx := context.Background()
	data, err := writer.CreateData(ctx, 1, "closing-plan", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := data.(*File).WriteAt(ctx, bytes.Repeat([]byte("x"), 4096), 0); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	authority := fixture.server.cfg.Authority
	var once sync.Once
	fixture.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return authority.Issue(principal, grant)
		case <-ctx.Done():
			return cluster.Credentials{}, ctx.Err()
		}
	}
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 16)
		_, err := data.(*File).ReadAt(ctx, buf, 0)
		readDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("read plan did not enter credential signing")
	}

	closeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	closeDone := make(chan error, 1)
	go func() {
		_, err := writer.call(closeCtx, "session.close", request{})
		closeDone <- err
	}()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("session close while signing: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("session close serialized behind credential signing")
	}
	close(release)

	select {
	case err := <-readDone:
		if err == nil {
			t.Fatal("read plan was published after its session closed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("read plan did not finish after its session closed")
	}

	fixture.server.mu.Lock()
	plans := len(fixture.server.plans)
	handles := len(fixture.server.handles)
	sessions := len(fixture.server.sessions)
	fixture.server.mu.Unlock()
	if plans != 0 || handles != 0 || sessions != 0 {
		t.Fatalf("closed session retained plans=%d handles=%d sessions=%d", plans, handles, sessions)
	}
}
