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

// blockingCreateData pauses the first real core CreateData after server
// admission. The rest of the calls pass through, allowing a second
// create_data to prove that the state lock was released.
type blockingCreateData struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingCreateData) CreateData(ctx context.Context, parent uint64, name string, size int64) (core.DataFile, error) {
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
			return nil, err
		}
	}
	return b.Access.CreateData(ctx, parent, name, size)
}

func newBlockingCreateDataFixture(t *testing.T, configure func(*ServerConfig)) (*integrationFixture, *blockingCreateData) {
	t.Helper()
	var blocked *blockingCreateData
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		if configure != nil {
			configure(config)
		}
		blocked = &blockingCreateData{
			Access:  config.FileSystem,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

// gateCreateAfterCore creates the real namespace entry and DataFile, then
// pauses before returning it to the server. A concurrent open can therefore
// publish the inode while create_data still owns an unpublished duplicate.
type gateCreateAfterCore struct {
	core.Access
	inode   chan uint64
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gateCreateAfterCore) CreateData(ctx context.Context, parent uint64, name string, size int64) (core.DataFile, error) {
	data, err := g.Access.CreateData(ctx, parent, name, size)
	if err != nil {
		return nil, err
	}
	first := false
	g.once.Do(func() {
		first = true
		g.inode <- data.Inode()
		close(g.entered)
	})
	if first {
		select {
		case <-g.release:
		case <-ctx.Done():
			_ = data.CloseLocal(context.WithoutCancel(ctx))
			return nil, ctx.Err()
		}
	}
	return data, nil
}

// cancelAfterCreateData returns the real DataFile only after the request context
// expires, forcing the server to exercise its unpublished-DataFile cleanup path.
type cancelAfterCreateData struct {
	core.Access
	data    chan core.DataFile
	entered chan struct{}
	once    sync.Once
}

func (c *cancelAfterCreateData) CreateData(ctx context.Context, parent uint64, name string, size int64) (core.DataFile, error) {
	data, err := c.Access.CreateData(ctx, parent, name, size)
	if err != nil {
		return nil, err
	}
	c.once.Do(func() {
		c.data <- data
		close(c.entered)
	})
	<-ctx.Done()
	return data, nil
}

type closeFailingCreateAccess struct {
	core.Access
	gate *blockingCloseGate
}

func (a *closeFailingCreateAccess) CreateData(ctx context.Context, parent uint64, name string, size int64) (core.DataFile, error) {
	data, err := a.Access.CreateData(ctx, parent, name, size)
	if err != nil {
		return nil, err
	}
	return &blockingCloseData{DataFile: data, gate: a.gate}, nil
}

type createDataResult struct {
	data core.DataFile
	err  error
}

func waitCreateDataResult(t *testing.T, ch <-chan createDataResult, what string) createDataResult {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
		return createDataResult{}
	}
}

// TestCreateDataReleasesStateLock pauses the real core transaction and verifies
// that a lookup and a second independent create_data complete while the first
// operation is in flight.
func TestCreateDataReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingCreateDataFixture(t, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := writer.Create(ctx, 1, "create-progress-target", meta.KindFile, 0600, 0, 0); err != nil {
		t.Fatal(err)
	}

	done := make(chan createDataResult, 1)
	go func() {
		data, err := writer.CreateData(ctx, 1, "create-progress-blocked", 0)
		done <- createDataResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-done:
		t.Fatalf("create_data finished before core CreateData blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("create_data did not reach core CreateData")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "create-progress-target"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup while create_data is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "create-progress-independent", 0)
	if err != nil {
		close(blocked.release)
		t.Fatalf("independent create_data while first is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		close(blocked.release)
		t.Fatalf("close independent data: %v", err)
	}

	close(blocked.release)
	result := waitCreateDataResult(t, done, "create_data")
	if result.err != nil {
		t.Fatalf("create_data: %v", result.err)
	}
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close created data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestCreateDataHandleSurvivesConcurrentRename proves that once the core
// create+open is linearized, a later rename may change the namespace entry but
// the returned handle still names the same inode and remains usable.
func TestCreateDataHandleSurvivesConcurrentRename(t *testing.T) {
	var gate *gateCreateAfterCore
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		gate = &gateCreateAfterCore{
			Access:  config.FileSystem,
			inode:   make(chan uint64, 1),
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = gate
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	created := make(chan createDataResult, 1)
	go func() {
		data, err := writer.CreateData(ctx, 1, "create-renamed", 0)
		created <- createDataResult{data, err}
	}()
	var inode uint64
	select {
	case inode = <-gate.inode:
	case <-ctx.Done():
		t.Fatal("create_data did not reach post-core gate")
	}
	probeCtx, cancelProbe := context.WithTimeout(ctx, 2*time.Second)
	defer cancelProbe()
	if err := writer.RenameEntry(probeCtx, 1, "create-renamed", 1, "create-renamed-new"); err != nil {
		close(gate.release)
		t.Fatalf("rename while create_data waits for server publication: %v", err)
	}
	close(gate.release)
	result := waitCreateDataResult(t, created, "create_data after rename")
	if result.err != nil {
		t.Fatalf("create_data after rename: %v", result.err)
	}
	if result.data.Inode() != inode {
		t.Fatalf("created inode %d want %d", result.data.Inode(), inode)
	}
	entry, err := result.data.Stat(ctx)
	if err != nil || entry.Inode != inode || entry.Name != "create-renamed-new" {
		t.Fatalf("handle after rename: %+v, %v", entry, err)
	}
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close created data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestCreateDataQuiesceAdmission verifies that an admitted namespace create is
// pinned until publication, a new create_data is rejected during the barrier,
// and read-only namespace work remains available.
func TestCreateDataQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockingCreateDataFixture(t, nil)
	writer := fixture.dial("writer", nil)
	reader := fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := writer.Create(ctx, 1, "create-quiesce-target", meta.KindFile, 0600, 0, 0); err != nil {
		t.Fatal(err)
	}

	done := make(chan createDataResult, 1)
	go func() {
		data, err := writer.CreateData(ctx, 1, "create-quiesce-blocked", 0)
		done <- createDataResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-done:
		t.Fatalf("create_data finished before core CreateData blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("create_data did not reach core CreateData")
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
	if _, err := writer.CreateData(probeCtx, 1, "create-quiesce-new", 0); !errors.Is(err, syscall.EBUSY) {
		close(blocked.release)
		t.Fatalf("create_data during quiesce = %v, want EBUSY", err)
	}
	if _, err := reader.Lookup(probeCtx, 1, "create-quiesce-target"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup during quiesce: %v", err)
	}
	select {
	case err := <-quiesceDone:
		close(blocked.release)
		t.Fatalf("quiesce completed while create_data was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(blocked.release)
	result := waitCreateDataResult(t, done, "create_data")
	if result.err != nil {
		t.Fatalf("create_data: %v", result.err)
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after create_data: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain create_data")
	}
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close created data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestCreateDataCancellationRecovers verifies that cancellation releases the
// pending handle reservation and mutation pin before a retry uses the real core
// path.
func TestCreateDataCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockingCreateDataFixture(t, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	createCtx, cancelCreate := context.WithTimeout(ctx, 300*time.Millisecond)
	done := make(chan createDataResult, 1)
	go func() {
		data, err := writer.CreateData(createCtx, 1, "create-cancel", 0)
		done <- createDataResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-done:
		cancelCreate()
		t.Fatalf("create_data finished before core CreateData blocked: %v", result.err)
	case <-ctx.Done():
		cancelCreate()
		t.Fatal("create_data did not reach core CreateData")
	}
	result := waitCreateDataResult(t, done, "canceled create_data")
	cancelCreate()
	if result.err == nil {
		t.Fatal("canceled create_data returned success")
	}
	// The client observes its deadline before the server consumes the
	// asynchronous cancel frame. Wait for the admitted operation to unwind
	// first; if the frame is lost, the release below lets it commit and the
	// atomic-completion branch documents that outcome instead of failing.
	canceled := waitMutationDrainedBounded(fixture.server, 2*time.Second)
	close(blocked.release)
	waitServerMutationsDrained(t, fixture.server)
	if !canceled {
		if _, err := writer.Lookup(ctx, 1, "create-cancel"); err != nil {
			t.Fatalf("completed create is not visible: %v", err)
		}
		// The handle is owned by the session even though this caller never
		// learned its id; session close reclaims it. Publish is all-or-nothing.
		assertOpenState(t, fixture.server, 1, 1)
		return
	}
	assertOpenState(t, fixture.server, 0, 0)

	retryCtx, cancelRetry := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRetry()
	data, err := writer.CreateData(retryCtx, 1, "create-cancel", 0)
	if err != nil {
		t.Fatalf("retry create_data: %v", err)
	}
	if err := data.Close(retryCtx); err != nil {
		t.Fatalf("close retry data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestCreateDataCleanupFailureDoesNotPublish forces the post-core request
// cancellation path and a failing CloseLocal. The operation must not report
// success or leak a server handle/reservation; the test separately cleans the
// underlying core DataFile to keep the fixture honest.
func TestCreateDataCleanupFailureDoesNotPublish(t *testing.T) {
	gate := &blockingCloseGate{entered: make(chan struct{}), release: make(chan struct{}), failures: 1}
	var access *cancelAfterCreateData
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		access = &cancelAfterCreateData{
			Access:  config.FileSystem,
			data:    make(chan core.DataFile, 1),
			entered: make(chan struct{}),
		}
		config.FileSystem = &closeFailingCreateAccess{Access: access, gate: gate}
	})
	writer := fixture.dial("writer", nil)
	requestCtx, cancelRequest := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelRequest()
	createCtx, cancelCreate := context.WithCancel(requestCtx)
	done := make(chan createDataResult, 1)
	go func() {
		data, err := writer.CreateData(createCtx, 1, "create-cleanup-failure", 0)
		done <- createDataResult{data, err}
	}()
	select {
	case <-access.entered:
	case result := <-done:
		cancelCreate()
		t.Fatalf("create_data finished before post-core cancellation gate: %v", result.err)
	case <-requestCtx.Done():
		cancelCreate()
		t.Fatal("create_data did not reach post-core cancellation gate")
	}
	cancelCreate()
	result := waitCreateDataResult(t, done, "create_data with failed cleanup")
	if result.err == nil {
		t.Fatal("create_data with failed cleanup returned success")
	}
	var raw core.DataFile
	select {
	case raw = <-access.data:
	case <-requestCtx.Done():
		t.Fatal("missing underlying DataFile ownership")
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
	fixture.server.mu.Lock()
	pending := fixture.server.pendingHandles
	fixture.server.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pendingHandles=%d want 0", pending)
	}
	cleanup, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelCleanup()
	if err := raw.CloseLocal(cleanup); err != nil {
		t.Fatalf("close underlying DataFile after test cleanup failure: %v", err)
	}
}

// TestCreateDataSessionEpochRejectsLatePublish closes the session after the
// namespace transaction completed but before publication. The late create must
// not install a handle after the close snapshot and must close its DataFile.
func TestCreateDataSessionEpochRejectsLatePublish(t *testing.T) {
	var gate *gateCreateAfterCore
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		gate = &gateCreateAfterCore{
			Access:  config.FileSystem,
			inode:   make(chan uint64, 1),
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = gate
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	writer.connectionMu.RLock()
	sessionID := writer.session
	writer.connectionMu.RUnlock()

	done := make(chan createDataResult, 1)
	go func() {
		data, err := writer.CreateData(ctx, 1, "create-session-close", 0)
		done <- createDataResult{data, err}
	}()
	select {
	case <-gate.entered:
	case result := <-done:
		t.Fatalf("create_data finished before post-core gate: %v", result.err)
	case <-ctx.Done():
		t.Fatal("create_data did not reach post-core gate")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- fixture.server.closeSession(ctx, sessionID) }()
	select {
	case err := <-closeDone:
		if err != nil {
			close(gate.release)
			t.Fatalf("close session: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(gate.release)
		t.Fatal("session close did not complete")
	}
	close(gate.release)
	result := waitCreateDataResult(t, done, "late create_data")
	if !errors.Is(result.err, syscall.EBADF) {
		t.Fatalf("late create_data error = %v, want EBADF", result.err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
	entry, err := fixture.storage.Lookup(ctx, 1, "create-session-close")
	if err != nil {
		t.Fatalf("linearized namespace entry disappeared: %v", err)
	}
	if entry.Inode == 0 {
		t.Fatal("linearized namespace entry has zero inode")
	}
}

// TestCreateDataMaxHandlesReservation proves that an in-flight create_data
// reserves the shared handle budget before its core call.
func TestCreateDataMaxHandlesReservation(t *testing.T) {
	fixture, blocked := newBlockingCreateDataFixture(t, func(config *ServerConfig) {
		config.MaxHandles = 1
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := writer.Create(ctx, 1, "create-budget-target", meta.KindFile, 0600, 0, 0); err != nil {
		t.Fatal(err)
	}

	done := make(chan createDataResult, 1)
	go func() {
		data, err := writer.CreateData(ctx, 1, "create-budget-blocked", 0)
		done <- createDataResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-done:
		t.Fatalf("create_data finished before core CreateData blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("create_data did not reach core CreateData")
	}
	if _, err := writer.CreateData(ctx, 1, "create-budget-second", 0); !errors.Is(err, syscall.EMFILE) {
		close(blocked.release)
		t.Fatalf("second create_data with reserved slot = %v, want EMFILE", err)
	}
	target, err := fixture.storage.Lookup(ctx, 1, "create-budget-target")
	if err != nil {
		close(blocked.release)
		t.Fatal(err)
	}
	if _, err := writer.RetainInode(ctx, target.Inode); !errors.Is(err, syscall.EMFILE) {
		close(blocked.release)
		t.Fatalf("inode.retain with reserved slot = %v, want EMFILE", err)
	}

	close(blocked.release)
	result := waitCreateDataResult(t, done, "budgeted create_data")
	if result.err != nil {
		t.Fatalf("create_data: %v", result.err)
	}
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close created data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestCreateDataJoinsConcurrentOpen covers the publication race in which an
// open sees the newly created inode while create_data is still returning from
// the core. Both requests must share one DataFile and cache entry.
func TestCreateDataJoinsConcurrentOpen(t *testing.T) {
	var gate *gateCreateAfterCore
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		gate = &gateCreateAfterCore{
			Access:  config.FileSystem,
			inode:   make(chan uint64, 1),
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = gate
	})
	writer := fixture.dial("writer", nil)
	peer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	created := make(chan createDataResult, 1)
	go func() {
		data, err := writer.CreateData(ctx, 1, "create-open-race", 0)
		created <- createDataResult{data, err}
	}()
	var inode uint64
	select {
	case inode = <-gate.inode:
	case <-ctx.Done():
		t.Fatal("create_data did not reach post-core gate")
	}
	opened, err := peer.OpenData(ctx, inode)
	if err != nil {
		close(gate.release)
		t.Fatalf("concurrent open: %v", err)
	}

	close(gate.release)
	result := waitCreateDataResult(t, created, "create_data after open")
	if result.err != nil {
		_ = opened.Close(ctx)
		t.Fatalf("create_data after concurrent open: %v", result.err)
	}
	fixture.server.mu.Lock()
	f := fixture.server.files[inode]
	handles := len(fixture.server.handles)
	files := len(fixture.server.files)
	pending := fixture.server.pendingHandles
	fixture.server.mu.Unlock()
	if f == nil || f.refs != 2 || handles != 2 || files != 1 || pending != 0 {
		_ = opened.Close(ctx)
		_ = result.data.Close(ctx)
		t.Fatalf("published race state: file=%+v handles=%d files=%d pending=%d", f, handles, files, pending)
	}
	if err := opened.Close(ctx); err != nil {
		t.Fatalf("close concurrent open: %v", err)
	}
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close created data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}
