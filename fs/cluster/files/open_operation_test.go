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

// blockingOpen decorates the real core filesystem and holds the first OpenData
// after server admission. The blocked call is released explicitly or by its
// request context.
type blockingOpen struct {
	core.Access
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingOpen) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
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
	return b.Access.OpenData(ctx, inode)
}

func newBlockingOpenFixture(t *testing.T, configure func(*ServerConfig)) (*integrationFixture, *blockingOpen) {
	t.Helper()
	var blocked *blockingOpen
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		if configure != nil {
			configure(config)
		}
		blocked = &blockingOpen{
			Access:  config.FileSystem,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		config.FileSystem = blocked
	})
	return fixture, blocked
}

// barrierOpen holds every admitted OpenData until the configured number have
// reached the core. It is used to prove concurrent publication shares one
// shared file and that the pending handle budget is enforced atomically.
type barrierOpen struct {
	core.Access
	mu      sync.Mutex
	waiting int
	total   int
	entered chan struct{}
	release chan struct{}
}

func (b *barrierOpen) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	b.mu.Lock()
	b.waiting++
	if b.waiting == b.total {
		close(b.entered)
	}
	b.mu.Unlock()
	select {
	case <-b.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return b.Access.OpenData(ctx, inode)
}

func (b *barrierOpen) RetainInode(ctx context.Context, inode uint64) (core.InodeReference, error) {
	provider, ok := b.Access.(core.InodeRetainer)
	if !ok {
		return nil, syscall.ENOTSUP
	}
	return provider.RetainInode(ctx, inode)
}

// cancelAfterOpen opens through the real core and then waits for the request
// context before returning the fresh DataFile. The server must detect the
// canceled publish and close the pending owner's DataFile.
type cancelAfterOpen struct {
	core.Access
	entered chan struct{}
	once    sync.Once
}

func (c *cancelAfterOpen) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	data, err := c.Access.OpenData(ctx, inode)
	if err != nil {
		return nil, err
	}
	c.once.Do(func() { close(c.entered) })
	<-ctx.Done()
	return data, nil
}

type blockingCloseGate struct {
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	mu       sync.Mutex
	failures int
}

type blockingCloseData struct {
	core.DataFile
	gate *blockingCloseGate
}

func (d *blockingCloseData) CloseLocal(ctx context.Context) error {
	if d.gate.takeFailure() {
		return syscall.EIO
	}
	d.gate.once.Do(func() { close(d.gate.entered) })
	select {
	case <-d.gate.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return d.DataFile.CloseLocal(ctx)
}

func (g *blockingCloseGate) takeFailure() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failures == 0 {
		return false
	}
	g.failures--
	return true
}

type blockingCloseAccess struct {
	core.Access
	mu    sync.Mutex
	gates map[uint64]*blockingCloseGate
}

func (a *blockingCloseAccess) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	data, err := a.Access.OpenData(ctx, inode)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	gate := a.gates[inode]
	a.mu.Unlock()
	if gate == nil {
		return data, nil
	}
	return &blockingCloseData{DataFile: data, gate: gate}, nil
}

func (a *blockingCloseAccess) arm(inode uint64, gate *blockingCloseGate) {
	a.mu.Lock()
	a.gates[inode] = gate
	a.mu.Unlock()
}

func newOpenTarget(t *testing.T, writer *Client, name string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entry, err := writer.Create(ctx, 1, name, meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return entry.Inode
}

type openResult struct {
	data core.DataFile
	err  error
}

func waitOpenResult(t *testing.T, ch <-chan openResult, what string) openResult {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
		return openResult{}
	}
}

func assertOpenState(t *testing.T, s *Server, handles, files int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if got := len(s.handles); got != handles {
		t.Fatalf("handles=%d want %d", got, handles)
	}
	if got := len(s.files); got != files {
		t.Fatalf("files=%d want %d", got, files)
	}
	if s.pendingHandles != 0 {
		t.Fatalf("pendingHandles=%d want 0", s.pendingHandles)
	}
}

// TestOpenReleasesStateLock pauses the real core open and verifies that
// unrelated namespace work and a second create_data complete while the state
// lock is released.
func TestOpenReleasesStateLock(t *testing.T) {
	fixture, blocked := newBlockingOpenFixture(t, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newOpenTarget(t, writer, "open-progress")

	openDone := make(chan openResult, 1)
	go func() {
		data, err := writer.OpenData(ctx, inode)
		openDone <- openResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-openDone:
		t.Fatalf("open finished before core OpenData blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("open did not reach core OpenData")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "open-progress"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup while open is blocked: %v", err)
	}
	probe, err := writer.CreateData(probeCtx, 1, "open-unrelated", 0)
	if err != nil {
		close(blocked.release)
		t.Fatalf("create_data while open is blocked: %v", err)
	}
	if err := probe.Close(probeCtx); err != nil {
		close(blocked.release)
		t.Fatalf("close unrelated data: %v", err)
	}

	close(blocked.release)
	result := waitOpenResult(t, openDone, "open")
	if result.err != nil {
		t.Fatalf("open: %v", result.err)
	}
	if result.data.Inode() != inode {
		t.Fatalf("opened inode %d want %d", result.data.Inode(), inode)
	}
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close opened data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestOpenQuiesceAdmission verifies an admitted open is pinned until its
// publication, a new open is rejected while the barrier is installed, and the
// barrier completes only after the admitted open publishes its shared file.
func TestOpenQuiesceAdmission(t *testing.T) {
	fixture, blocked := newBlockingOpenFixture(t, nil)
	writer := fixture.dial("writer", nil)
	reader := fixture.dial("reader", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newOpenTarget(t, writer, "open-quiesce")

	openDone := make(chan openResult, 1)
	go func() {
		data, err := writer.OpenData(ctx, inode)
		openDone <- openResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-openDone:
		t.Fatalf("open finished before core OpenData blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("open did not reach core OpenData")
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
	if _, err := writer.OpenData(rejectedCtx, inode); !errors.Is(err, syscall.EBUSY) {
		close(blocked.release)
		t.Fatalf("open during quiesce: %v", err)
	}
	if _, err := reader.Lookup(rejectedCtx, 1, "open-quiesce"); err != nil {
		close(blocked.release)
		t.Fatalf("lookup during quiesce: %v", err)
	}
	select {
	case err := <-quiesceDone:
		close(blocked.release)
		t.Fatalf("quiesce completed while open was in flight: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(blocked.release)
	result := waitOpenResult(t, openDone, "open")
	if result.err != nil {
		t.Fatalf("open: %v", result.err)
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce after open: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiesce did not drain the open")
	}
	fixture.server.mu.Lock()
	f := fixture.server.files[inode]
	if f == nil || f.refs != 1 {
		fixture.server.mu.Unlock()
		t.Fatalf("published shared file = %+v", f)
	}
	fixture.server.mu.Unlock()
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close opened data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestOpenCancellationRecovers exercises the pre-core cancellation path: the
// pending handle slot and mutation pin must be released, and a retry must use
// the real core path successfully.
func TestOpenCancellationRecovers(t *testing.T) {
	fixture, blocked := newBlockingOpenFixture(t, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newOpenTarget(t, writer, "open-cancel")

	openCtx, cancelOpen := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelOpen()
	openDone := make(chan openResult, 1)
	go func() {
		data, err := writer.OpenData(openCtx, inode)
		openDone <- openResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-openDone:
		t.Fatalf("open finished before core OpenData blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("open did not reach core OpenData")
	}
	result := waitOpenResult(t, openDone, "expired open")
	if result.err == nil {
		t.Fatal("expired open returned success")
	}
	defer close(blocked.release)
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)

	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRetry()
	data, err := writer.OpenData(retryCtx, inode)
	if err != nil {
		t.Fatalf("retry open: %v", err)
	}
	if data.Inode() != inode {
		t.Fatalf("retry inode %d want %d", data.Inode(), inode)
	}
	if err := data.Close(retryCtx); err != nil {
		t.Fatalf("close retry data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestOpenCancellationAfterCoreOpen verifies that a DataFile which was already
// opened is closed by the pending owner when the request context expires before
// publication. It must not create a handle or a shared-file entry.
func TestOpenCancellationAfterCoreOpen(t *testing.T) {
	var blocked *cancelAfterOpen
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		blocked = &cancelAfterOpen{Access: config.FileSystem, entered: make(chan struct{})}
		config.FileSystem = blocked
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newOpenTarget(t, writer, "open-cancel-after")

	openCtx, cancelOpen := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelOpen()
	openDone := make(chan openResult, 1)
	go func() {
		data, err := writer.OpenData(openCtx, inode)
		openDone <- openResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-openDone:
		t.Fatalf("open finished before core OpenData returned: %v", result.err)
	case <-ctx.Done():
		t.Fatal("open did not reach core OpenData")
	}
	result := waitOpenResult(t, openDone, "expired open")
	if result.err == nil {
		t.Fatal("expired open returned success")
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestOpenSessionEpochRejectsLatePublish closes the session while a real core
// open is blocked. The late publisher must close its new DataFile instead of
// installing a handle after the session close snapshot.
func TestOpenSessionEpochRejectsLatePublish(t *testing.T) {
	fixture, blocked := newBlockingOpenFixture(t, nil)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newOpenTarget(t, writer, "open-session-close")
	writer.connectionMu.RLock()
	sessionID := writer.session
	writer.connectionMu.RUnlock()

	openDone := make(chan openResult, 1)
	go func() {
		data, err := writer.OpenData(ctx, inode)
		openDone <- openResult{data, err}
	}()
	select {
	case <-blocked.entered:
	case result := <-openDone:
		t.Fatalf("open finished before core OpenData blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("open did not reach core OpenData")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- fixture.server.closeSession(ctx, sessionID) }()
	select {
	case err := <-closeDone:
		if err != nil {
			close(blocked.release)
			t.Fatalf("close session: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(blocked.release)
		t.Fatal("session close did not complete")
	}
	close(blocked.release)
	result := waitOpenResult(t, openDone, "late open")
	if !errors.Is(result.err, syscall.EBADF) {
		t.Fatalf("late open error = %v, want EBADF", result.err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestOpenConcurrentOpenersShareFile drives several real WebSocket opens of one
// inode through a core barrier. All admitted opens must attach to one shared
// file, and the reservation must be released exactly once per attempt.
func TestOpenConcurrentOpenersShareFile(t *testing.T) {
	var barrier *barrierOpen
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		barrier = &barrierOpen{Access: config.FileSystem, total: 8, entered: make(chan struct{}), release: make(chan struct{})}
		config.FileSystem = barrier
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newOpenTarget(t, writer, "open-shared")

	done := make(chan openResult, 8)
	for i := 0; i < 8; i++ {
		go func() {
			data, err := writer.OpenData(ctx, inode)
			done <- openResult{data, err}
		}()
	}
	select {
	case <-barrier.entered:
	case <-ctx.Done():
		t.Fatal("opens did not reach core OpenData")
	}
	close(barrier.release)
	opened := make([]core.DataFile, 0, 8)
	for i := 0; i < 8; i++ {
		result := waitOpenResult(t, done, "concurrent open")
		if result.err != nil {
			t.Fatalf("concurrent open: %v", result.err)
		}
		if result.data.Inode() != inode {
			t.Fatalf("concurrent inode %d want %d", result.data.Inode(), inode)
		}
		opened = append(opened, result.data)
	}
	fixture.server.mu.Lock()
	f := fixture.server.files[inode]
	if f == nil || f.refs != 8 {
		fixture.server.mu.Unlock()
		t.Fatalf("shared file refs = %+v", f)
	}
	fixture.server.mu.Unlock()
	for _, data := range opened {
		if err := data.Close(ctx); err != nil {
			t.Fatalf("close concurrent data: %v", err)
		}
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestOpenMaxHandlesReservation proves that pending opens reserve the handle
// budget before their core calls, so a fourth admitted core call cannot exceed
// a MaxHandles limit of three.
func TestOpenMaxHandlesReservation(t *testing.T) {
	var barrier *barrierOpen
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		config.MaxHandles = 3
		barrier = &barrierOpen{Access: config.FileSystem, total: 3, entered: make(chan struct{}), release: make(chan struct{})}
		config.FileSystem = barrier
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newOpenTarget(t, writer, "open-budget")

	done := make(chan openResult, 3)
	for i := 0; i < 3; i++ {
		go func() {
			data, err := writer.OpenData(ctx, inode)
			done <- openResult{data, err}
		}()
	}
	select {
	case <-barrier.entered:
	case <-ctx.Done():
		t.Fatal("opens did not reach core OpenData")
	}
	rejectedCtx, cancelRejected := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelRejected()
	if _, err := writer.OpenData(rejectedCtx, inode); !errors.Is(err, syscall.EMFILE) {
		close(barrier.release)
		t.Fatalf("fourth open error = %v, want EMFILE", err)
	}
	close(barrier.release)
	opened := make([]core.DataFile, 0, 3)
	for i := 0; i < 3; i++ {
		result := waitOpenResult(t, done, "budgeted open")
		if result.err != nil {
			t.Fatalf("budgeted open: %v", result.err)
		}
		opened = append(opened, result.data)
	}
	fixture.server.mu.Lock()
	f := fixture.server.files[inode]
	if f == nil || f.refs != 3 || len(fixture.server.handles) != 3 || fixture.server.pendingHandles != 0 {
		fixture.server.mu.Unlock()
		t.Fatalf("budget state: file=%+v handles=%d pending=%d", f, len(fixture.server.handles), fixture.server.pendingHandles)
	}
	fixture.server.mu.Unlock()
	if err := opened[0].Close(ctx); err != nil {
		t.Fatalf("close first data: %v", err)
	}
	fixture.server.mu.Lock()
	f = fixture.server.files[inode]
	if f == nil || f.refs != 2 || len(fixture.server.handles) != 2 {
		fixture.server.mu.Unlock()
		t.Fatalf("after close: file=%+v handles=%d", f, len(fixture.server.handles))
	}
	fixture.server.mu.Unlock()

	extra, err := writer.OpenData(ctx, inode)
	if err != nil {
		t.Fatalf("open after budget release: %v", err)
	}
	fixture.server.mu.Lock()
	f = fixture.server.files[inode]
	if f == nil || f.refs != 3 || len(fixture.server.handles) != 3 || fixture.server.pendingHandles != 0 {
		fixture.server.mu.Unlock()
		t.Fatalf("after refill: file=%+v handles=%d pending=%d", f, len(fixture.server.handles), fixture.server.pendingHandles)
	}
	fixture.server.mu.Unlock()
	for _, data := range append(opened[1:], extra) {
		if err := data.Close(ctx); err != nil {
			t.Fatalf("close budget data: %v", err)
		}
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

// TestOpenEvictsIdleFileOutsideStateLock constructs the legacy zero-reference
// cache state and proves eviction waits for CloseLocal without holding
// Server.mu. A lookup must complete while the victim close is blocked.
func TestOpenEvictsIdleFileOutsideStateLock(t *testing.T) {
	var access *blockingCloseAccess
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		config.MaxHandles = 2
		access = &blockingCloseAccess{Access: config.FileSystem, gates: make(map[uint64]*blockingCloseGate)}
		config.FileSystem = access
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	first := newOpenTarget(t, writer, "evict-first")
	second := newOpenTarget(t, writer, "evict-second")
	gate := &blockingCloseGate{entered: make(chan struct{}), release: make(chan struct{})}
	access.arm(first, gate)
	access.arm(second, gate)

	firstData, err := writer.OpenData(ctx, first)
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	secondData, err := writer.OpenData(ctx, second)
	if err != nil {
		t.Fatalf("open second: %v", err)
	}
	ghostOpenHandle(t, fixture.server, firstData)
	ghostOpenHandle(t, fixture.server, secondData)
	fixture.server.mu.Lock()
	if len(fixture.server.files) != 2 || len(fixture.server.handles) != 0 {
		fixture.server.mu.Unlock()
		t.Fatalf("ghost state: files=%d handles=%d", len(fixture.server.files), len(fixture.server.handles))
	}
	fixture.server.mu.Unlock()

	target := newOpenTarget(t, writer, "evict-target")
	openDone := make(chan openResult, 1)
	go func() {
		data, err := writer.OpenData(ctx, target)
		openDone <- openResult{data, err}
	}()
	select {
	case <-gate.entered:
	case result := <-openDone:
		t.Fatalf("open finished before victim CloseLocal blocked: %v", result.err)
	case <-ctx.Done():
		t.Fatal("open did not reach victim eviction")
	}

	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelProbe()
	if _, err := writer.Lookup(probeCtx, 1, "evict-target"); err != nil {
		close(gate.release)
		t.Fatalf("lookup while victim close is blocked: %v", err)
	}
	fixture.server.mu.Lock()
	retiring := 0
	var victimInode uint64
	for inode, f := range fixture.server.files {
		if f.retiring {
			retiring++
			victimInode = inode
		}
	}
	pending := fixture.server.pendingHandles
	fixture.server.mu.Unlock()
	if retiring != 1 || pending != 1 {
		close(gate.release)
		t.Fatalf("retiring=%d pending=%d want 1/1", retiring, pending)
	}
	victimName := "evict-first"
	if victimInode == second {
		victimName = "evict-second"
	}
	if err := writer.Unlink(probeCtx, 1, victimName, meta.UnlinkAny); !errors.Is(err, syscall.EAGAIN) {
		close(gate.release)
		t.Fatalf("unlink while victim CloseLocal is blocked = %v, want EAGAIN", err)
	}
	if err := writer.Remove(probeCtx, victimInode); !errors.Is(err, syscall.EAGAIN) {
		close(gate.release)
		t.Fatalf("remove while victim CloseLocal is blocked = %v, want EAGAIN", err)
	}
	if err := writer.Rename(probeCtx, victimInode, 1, victimName+"-renamed"); !errors.Is(err, syscall.EAGAIN) {
		close(gate.release)
		t.Fatalf("rename while victim CloseLocal is blocked = %v, want EAGAIN", err)
	}
	if err := writer.RenameEntry(probeCtx, 1, victimName, 1, victimName+"-entry"); !errors.Is(err, syscall.EAGAIN) {
		close(gate.release)
		t.Fatalf("rename_entry while victim CloseLocal is blocked = %v, want EAGAIN", err)
	}
	if _, err := writer.Lookup(probeCtx, 1, victimName); err != nil {
		close(gate.release)
		t.Fatalf("victim name changed before CloseLocal completed: %v", err)
	}

	close(gate.release)
	result := waitOpenResult(t, openDone, "eviction open")
	if result.err != nil {
		t.Fatalf("open after eviction: %v", result.err)
	}
	if result.data.Inode() != target {
		t.Fatalf("eviction target inode=%d want %d", result.data.Inode(), target)
	}
	if err := writer.Unlink(ctx, 1, victimName, meta.UnlinkAny); err != nil {
		t.Fatalf("unlink victim after eviction: %v", err)
	}
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close eviction target: %v", err)
	}
	fixture.server.mu.Lock()
	remaining := 0
	for inode, f := range fixture.server.files {
		if inode == first || inode == second {
			remaining++
			if f.refs != 0 {
				fixture.server.mu.Unlock()
				t.Fatalf("remaining ghost refs=%d", f.refs)
			}
		}
	}
	files := len(fixture.server.files)
	handles := len(fixture.server.handles)
	fixture.server.mu.Unlock()
	if remaining != 1 || files != 1 || handles != 0 {
		t.Fatalf("after eviction: remaining=%d files=%d handles=%d", remaining, files, handles)
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestOpenEvictionFailureRetries verifies that a failed victim CloseLocal
// clears retiring, leaves the cache entry intact and is retried by a later
// open instead of leaking the victim handle.
func TestOpenEvictionFailureRetries(t *testing.T) {
	var access *blockingCloseAccess
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		config.MaxHandles = 2
		access = &blockingCloseAccess{Access: config.FileSystem, gates: make(map[uint64]*blockingCloseGate)}
		config.FileSystem = access
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	first := newOpenTarget(t, writer, "evict-fail-first")
	second := newOpenTarget(t, writer, "evict-fail-second")
	gate := &blockingCloseGate{entered: make(chan struct{}), release: make(chan struct{}), failures: 2}
	access.arm(first, gate)
	access.arm(second, gate)

	firstData, err := writer.OpenData(ctx, first)
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	secondData, err := writer.OpenData(ctx, second)
	if err != nil {
		t.Fatalf("open second: %v", err)
	}
	ghostOpenHandle(t, fixture.server, firstData)
	ghostOpenHandle(t, fixture.server, secondData)

	target := newOpenTarget(t, writer, "evict-fail-target")
	if _, err := writer.OpenData(ctx, target); !errors.Is(err, syscall.EMFILE) {
		t.Fatalf("open with two failed victims = %v, want EMFILE", err)
	}
	fixture.server.mu.Lock()
	for _, inode := range []uint64{first, second} {
		f := fixture.server.files[inode]
		if f == nil || f.refs != 0 || f.retiring {
			fixture.server.mu.Unlock()
			t.Fatalf("failed victim %d = %+v", inode, f)
		}
	}
	if pending := fixture.server.pendingHandles; pending != 0 {
		fixture.server.mu.Unlock()
		t.Fatalf("pendingHandles=%d want 0", pending)
	}
	fixture.server.mu.Unlock()

	close(gate.release)
	data, err := writer.OpenData(ctx, target)
	if err != nil {
		t.Fatalf("retry open after eviction failure: %v", err)
	}
	if err := data.Close(ctx); err != nil {
		t.Fatalf("close retry data: %v", err)
	}
	fixture.server.mu.Lock()
	files := len(fixture.server.files)
	handles := len(fixture.server.handles)
	fixture.server.mu.Unlock()
	if files != 1 || handles != 0 {
		t.Fatalf("after retry files=%d handles=%d want 1/0", files, handles)
	}
	waitServerMutationsDrained(t, fixture.server)
}

// TestOpenBudgetCountsAgainstInodeRetain proves a pending open reserves the
// same handle budget consumed by inode.retain and create_data.
func TestOpenBudgetCountsAgainstInodeRetain(t *testing.T) {
	var barrier *barrierOpen
	fixture := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(config *ServerConfig) {
		config.MaxHandles = 1
		barrier = &barrierOpen{Access: config.FileSystem, total: 1, entered: make(chan struct{}), release: make(chan struct{})}
		config.FileSystem = barrier
	})
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	inode := newOpenTarget(t, writer, "open-budget-retain")

	done := make(chan openResult, 1)
	go func() {
		data, err := writer.OpenData(ctx, inode)
		done <- openResult{data, err}
	}()
	select {
	case <-barrier.entered:
	case <-ctx.Done():
		t.Fatal("open did not reach core OpenData")
	}
	if _, err := writer.RetainInode(ctx, inode); !errors.Is(err, syscall.EMFILE) {
		close(barrier.release)
		t.Fatalf("inode.retain with pending open = %v, want EMFILE", err)
	}
	if _, err := writer.CreateData(ctx, 1, "open-budget-create", 0); !errors.Is(err, syscall.EMFILE) {
		close(barrier.release)
		t.Fatalf("create_data with pending open = %v, want EMFILE", err)
	}
	close(barrier.release)
	result := waitOpenResult(t, done, "budget open")
	if result.err != nil {
		t.Fatalf("budget open: %v", result.err)
	}
	if err := result.data.Close(ctx); err != nil {
		t.Fatalf("close budget open: %v", err)
	}

	reference, err := writer.RetainInode(ctx, inode)
	if err != nil {
		t.Fatalf("inode.retain after pending open: %v", err)
	}
	if err := reference.Close(ctx); err != nil {
		t.Fatalf("release retained inode: %v", err)
	}
	created, err := writer.CreateData(ctx, 1, "open-budget-create", 0)
	if err != nil {
		t.Fatalf("create_data after pending open: %v", err)
	}
	if err := created.Close(ctx); err != nil {
		t.Fatalf("close created data: %v", err)
	}
	waitServerMutationsDrained(t, fixture.server)
	assertOpenState(t, fixture.server, 0, 0)
}

func ghostOpenHandle(t *testing.T, s *Server, data core.DataFile) {
	t.Helper()
	file, ok := data.(*File)
	if !ok {
		t.Fatalf("open returned %T, want *File", data)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.handles[file.id]
	if !ok {
		t.Fatalf("handle %q is missing", file.id)
	}
	shared := s.files[file.inode]
	if shared == nil || h.file != shared || shared.refs != 1 {
		t.Fatalf("handle state: shared=%p handle=%p refs=%d", shared, h.file, shared.refs)
	}
	delete(s.handles, file.id)
	shared.refs = 0
}
