package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// This is a controllable durable-lease surface, not a consensus simulation.
// The actual request transport, filesystem, placement and RF3 fixture are real.
type beginBlockedLeases struct {
	*cleanupBatchLeases
	armed    atomic.Bool
	entered  chan writerlease.Request
	contexts chan context.Context
	unblock  chan struct{}
	once     sync.Once
	calls    atomic.Int32
	expired  atomic.Bool
}

func newBeginBlockedLeases(blockCleanup bool) *beginBlockedLeases {
	return &beginBlockedLeases{cleanupBatchLeases: newCleanupBatchLeases(blockCleanup), entered: make(chan writerlease.Request, 8), contexts: make(chan context.Context, 8), unblock: make(chan struct{})}
}

func (l *beginBlockedLeases) resumeAcquire() { l.once.Do(func() { close(l.unblock) }) }

func (l *beginBlockedLeases) Acquire(ctx context.Context, req writerlease.Request) (writerlease.Record, error) {
	l.calls.Add(1)
	if l.armed.Swap(false) {
		l.contexts <- ctx
		l.entered <- req
		// Deliberately allow a successful late result after cancellation.
		<-l.unblock
		ctx = context.WithoutCancel(ctx)
	}
	record, err := l.cleanupBatchLeases.Acquire(ctx, req)
	if err == nil && l.expired.Load() {
		record.Expires = time.Now().Add(-time.Second)
		l.mu.Lock()
		l.records[record.ID] = record
		l.mu.Unlock()
	}
	return record, err
}

func beginFixture(t *testing.T, leases *beginBlockedLeases, maxPlans int) *directFixture {
	t.Helper()
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) { cfg.Leases, cfg.MaxPlans = leases, maxPlans }, "raw")
	t.Cleanup(leases.resume)
	t.Cleanup(leases.resumeAcquire)
	return f
}

func beginFile(t *testing.T, c *Client, name string) *File {
	t.Helper()
	file, err := c.CreateData(t.Context(), 1, name, 0)
	if err != nil {
		t.Fatal(err)
	}
	return file.(*File)
}

// The fake lease surface exercises request ownership, not native metadata
// admission. Seed through the real local core/backend boundary before arming
// RPC work; bbolt correctly refuses a direct mapping with a durable admission
// callback, and must not be taught to bypass that check for this fixture.
func seedBeginData(t *testing.T, f *directFixture, file *File, data []byte) {
	t.Helper()
	local, err := f.core.OpenData(t.Context(), file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	defer local.CloseLocal(context.Background())
	if n, err := local.WriteAt(t.Context(), data, 0); err != nil || n != len(data) {
		t.Fatalf("local fixture seed n=%d err=%v", n, err)
	}
	if err := local.Sync(t.Context(), true); err != nil {
		t.Fatalf("fixture backend Sync: %v", err)
	}
}

func startBeginRPC(ctx context.Context, file *File, method string, q request) <-chan prepareResult {
	done := make(chan prepareResult, 1)
	go func() {
		r, err := file.call(ctx, method, q)
		done <- prepareResult{r, err}
	}()
	return done
}

func awaitBeginRPC(t *testing.T, done <-chan prepareResult) prepareResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("direct RPC did not finish")
		return prepareResult{}
	}
}

func awaitBeginAcquire(t *testing.T, leases *beginBlockedLeases) writerlease.Request {
	t.Helper()
	select {
	case req := <-leases.entered:
		return req
	case <-time.After(3 * time.Second):
		t.Fatal("direct.begin did not reach durable Acquire")
		return writerlease.Request{}
	}
}

func awaitBeginState(t *testing.T, s *Server, predicate func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for {
		if err := lockContext(ctx, &s.mu); err != nil {
			t.Fatalf("namespace state remained blocked: %v", err)
		}
		ok := predicate()
		s.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("begin state did not reach expected boundary")
		case <-time.After(time.Millisecond):
		}
	}
}

func assertBeginDrained(t *testing.T, s *Server) {
	t.Helper()
	awaitBeginState(t, s, func() bool { return s.pendingBegins == 0 && s.mutationOps == 0 })
}

func TestDirectBeginAcquireReleasesStateAndFileLocks(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	f := beginFixture(t, leases, 1)
	file, other := beginFile(t, f.client, "begin-acquire"), beginFile(t, f.peer, "begin-other")
	leases.armed.Store(true)
	done := startBeginRPC(t.Context(), file, "direct.begin", request{Size: 1})
	req := awaitBeginAcquire(t, leases)
	probeCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := f.peer.GetAttr(probeCtx, other.Inode()); err != nil {
		t.Fatalf("unrelated GetAttr blocked by durable Acquire: %v", err)
	}
	f.server.mu.Lock()
	shared := f.server.files[file.Inode()]
	if f.server.pendingBegins != 1 || f.server.mutationOps != 1 || len(f.server.leases) != 0 || len(f.server.cleanupSlots) != 1 || shared.pendingBegin == nil {
		t.Error("pending begin did not retain its bounded mutation/cleanup ownership")
	}
	if !shared.mu.TryLock() {
		t.Error("durable Acquire retained the file mutex")
	} else {
		shared.mu.Unlock()
	}
	f.server.mu.Unlock()
	for _, method := range []string{"direct.begin", "direct.append"} {
		if _, err := other.call(t.Context(), method, request{Size: 1}); !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("pending begin did not consume %s MaxPlans capacity: %v", method, err)
		}
	}
	if leases.calls.Load() != 1 {
		t.Fatal("full pending budget reached another durable Acquire")
	}
	if _, err := file.call(t.Context(), "file.truncate", request{Size: 1}); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("pending begin failed to exclude same-inode truncate: %v", err)
	}
	leases.resumeAcquire()
	result := awaitBeginRPC(t, done)
	if result.err != nil || result.reply.Direct == nil || result.reply.Direct.ID != req.ID {
		t.Fatalf("begin publication: plan=%t err=%v", result.reply.Direct != nil, result.err)
	}
	assertBeginDrained(t, f.server)
	abortCleanupPlan(t, file, *result.reply.Direct)
	call := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(call.records) != 1 || call.records[0].ID != req.ID {
		t.Fatal("cleanup did not receive the exact acquired record")
	}
	waitCleanupTasks(t, f.server)
	if len(f.server.cleanupSlots) != 0 || leases.scalars.Load() != 0 {
		t.Fatal("cleanup leaked a permit or used scalar Release")
	}
}

func TestDirectBeginPostAcquireFailureReturnsCapacity(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	f := beginFixture(t, leases, 1)
	file, other := beginFile(t, f.client, "begin-failure"), beginFile(t, f.peer, "begin-reuse")
	leases.armed.Store(true)
	done := startBeginRPC(t.Context(), file, "direct.begin", request{Size: 1, GrantFormat: 999})
	req := awaitBeginAcquire(t, leases)
	leases.resumeAcquire()
	if got := awaitBeginRPC(t, done); !errors.Is(got.err, syscall.EPROTONOSUPPORT) {
		t.Fatalf("post-Acquire failure: %v", got.err)
	}
	assertBeginDrained(t, f.server)
	call := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(call.records) != 1 || call.records[0].ID != req.ID {
		t.Fatal("failed begin lost acquired cleanup token")
	}
	waitCleanupTasks(t, f.server)
	r, err := other.call(t.Context(), "direct.begin", request{Size: 1})
	if err != nil || r.Direct == nil {
		t.Fatalf("failed begin did not return capacity: %v", err)
	}
	abortCleanupPlan(t, other, *r.Direct)
}

type beginPanicFile struct {
	core.DataFile
	externalFile
	snapshot atomic.Bool
	inode    atomic.Bool
}

func (f *beginPanicFile) Inode() uint64 {
	if f.inode.Swap(false) {
		panic("injected begin inode panic")
	}
	return f.DataFile.Inode()
}

func (f *beginPanicFile) ExternalSnapshot(ctx context.Context) (meta.Entry, error) {
	if f.snapshot.Swap(false) {
		panic("injected begin snapshot panic")
	}
	return f.externalFile.ExternalSnapshot(ctx)
}

func TestDirectBeginPanicReleasesOwnership(t *testing.T) {
	for _, where := range []string{"snapshot", "inode"} {
		t.Run(where, func(t *testing.T) {
			leases := newBeginBlockedLeases(false)
			f := beginFixture(t, leases, 1)
			file := beginFile(t, f.client, "begin-panic")
			var recovered atomic.Int32
			// A recovery boundary belongs to the embedding handler. Use a
			// second actual authenticated RPC endpoint to exercise unwinding
			// without crashing the test process's normal RPC owner.
			rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: f.server.cfg.ClusterID, NodeID: f.server.cfg.NodeID, Keys: f.server.cfg.Keys, Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (result any, err error) {
				defer func() {
					if recover() != nil {
						recovered.Add(1)
						result, err = failure(syscall.EIO), nil
					}
				}()
				return f.server.handle(ctx, p, method, raw)
			}})
			if err != nil {
				t.Fatal(err)
			}
			h := httptest.NewServer(rpc)
			client, err := Dial(t.Context(), ClientConfig{Server: h.URL, ClusterID: "direct", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close(); _ = rpc.Close(context.Background()); h.Close() })
			opened, err := client.OpenData(t.Context(), file.Inode())
			if err != nil {
				t.Fatal(err)
			}
			f.server.mu.Lock()
			shared := f.server.files[file.Inode()]
			panics := &beginPanicFile{DataFile: shared.file, externalFile: shared.file.(externalFile)}
			shared.file = panics
			if where == "snapshot" {
				panics.snapshot.Store(true)
			} else {
				panics.inode.Store(true)
			}
			f.server.mu.Unlock()
			if _, err := opened.(*File).call(t.Context(), "direct.begin", request{Size: 1}); !errors.Is(err, syscall.EIO) || recovered.Load() != 1 {
				t.Fatalf("panic did not unwind through authenticated handler: %v", err)
			}
			assertBeginDrained(t, f.server)
			if len(f.server.cleanupSlots) != 0 || !shared.mu.TryLock() {
				t.Fatal("panic leaked cleanup permit or inode mutex")
			}
			shared.mu.Unlock()
			r, err := opened.(*File).call(t.Context(), "direct.begin", request{Size: 1})
			if err != nil || r.Direct == nil {
				t.Fatalf("same-inode begin after recovered panic: %v", err)
			}
			abortCleanupPlan(t, opened.(*File), *r.Direct)
		})
	}
}

func TestDirectBeginSnapshotAndLegacyWaiterReleaseState(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	var captureWaiter atomic.Bool
	waiterContexts := make(chan context.Context, 1)
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Leases, cfg.MaxPlans = leases, 3
		cfg.Gate = func(ctx context.Context) error {
			if captureWaiter.Swap(false) {
				waiterContexts <- ctx
			}
			return nil
		}
	}, "raw")
	t.Cleanup(leases.resume)
	t.Cleanup(leases.resumeAcquire)
	file, other := beginFile(t, f.client, "begin-snapshot"), beginFile(t, f.peer, "begin-snapshot-other")
	cs := f.core.ChunkSize()
	seedBeginData(t, f, file, bytes.Repeat([]byte{'s'}, 2*cs))
	opened, err := f.peer.OpenData(t.Context(), file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	peer := opened.(*File)
	active, err := file.call(t.Context(), "direct.begin", request{Offset: 0, Size: 1})
	if err != nil || active.Direct == nil {
		t.Fatalf("existing window: %v", err)
	}
	f.server.mu.Lock()
	shared := f.server.files[file.Inode()]
	blocked := &blockingDirectSnapshotFile{DataFile: shared.file, externalFile: shared.file.(externalFile), entered: make(chan struct{}), release: make(chan struct{})}
	shared.file = blocked
	before := f.server.sessions[f.client.session].touched
	f.server.mu.Unlock()
	var once sync.Once
	resume := func() { once.Do(func() { close(blocked.release) }) }
	defer resume()
	done := startBeginRPC(t.Context(), peer, "direct.begin", request{Offset: int64(cs), Size: 1})
	select {
	case <-blocked.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("begin did not reach blocked snapshot")
	}
	renew := startBeginRPC(t.Context(), file, "direct.renew", request{Lease: active.Direct.ID, LeaseEpoch: active.Direct.LeaseEpoch, LeaseFence: active.Direct.LeaseFence})
	// touchSession proves the existing-window legacy RPC reached the state
	// gate before probing another inode. An old s.mu -> f.mu wait would
	// convoy the probe even if begin itself released s.mu.
	awaitBeginState(t, f.server, func() bool { return f.server.sessions[f.client.session].touched.After(before) })
	probeCtx, cancelProbe := context.WithTimeout(t.Context(), time.Second)
	defer cancelProbe()
	if _, err := f.peer.GetAttr(probeCtx, other.Inode()); err != nil {
		t.Fatalf("legacy waiter indirectly pinned namespace during snapshot: %v", err)
	}
	if _, err := file.call(t.Context(), "direct.begin", request{Size: 1}); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("same-inode pending conflict: %v", err)
	}
	f.server.mu.Lock()
	beforeAbort := f.server.sessions[f.client.session].touched
	f.server.mu.Unlock()
	waitCtx, cancelWait := context.WithCancel(t.Context())
	defer cancelWait()
	captureWaiter.Store(true)
	waiter := startBeginRPC(waitCtx, file, "direct.abort", request{Lease: active.Direct.ID})
	var waiterContext context.Context
	select {
	case waiterContext = <-waiterContexts:
	case <-time.After(time.Second):
		t.Fatal("legacy waiter did not reach authority admission")
	}
	awaitBeginState(t, f.server, func() bool { return f.server.sessions[f.client.session].touched.After(beforeAbort) })
	cancelWait()
	select {
	case <-waiterContext.Done():
	case <-time.After(time.Second):
		t.Fatal("cancellation did not reach legacy waiter")
	}
	if got := awaitBeginRPC(t, waiter); got.err == nil {
		t.Fatal("legacy pending-owner wait ignored cancellation")
	}
	resume()
	if got := awaitBeginRPC(t, renew); got.err != nil || got.reply.Direct == nil {
		t.Fatalf("existing disjoint window did not resume: %v", got.err)
	}
	second := awaitBeginRPC(t, done)
	if second.err != nil || second.reply.Direct == nil {
		t.Fatalf("second disjoint window did not publish: %v", second.err)
	}
	abortCleanupPlan(t, file, *active.Direct)
	abortCleanupPlan(t, peer, *second.reply.Direct)
	assertBeginDrained(t, f.server)
}

func TestDirectBeginSnapshotCancellationReturnsCapacity(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	f := beginFixture(t, leases, 1)
	file := beginFile(t, f.client, "begin-snapshot-cancel")
	f.server.mu.Lock()
	shared := f.server.files[file.Inode()]
	blocked := &blockingDirectSnapshotFile{DataFile: shared.file, externalFile: shared.file.(externalFile), entered: make(chan struct{}), release: make(chan struct{})}
	shared.file = blocked
	f.server.mu.Unlock()
	var once sync.Once
	resume := func() { once.Do(func() { close(blocked.release) }) }
	defer resume()
	ctx, cancel := context.WithCancel(t.Context())
	done := startBeginRPC(ctx, file, "direct.begin", request{Size: 1})
	select {
	case <-blocked.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("snapshot did not start")
	}
	cancel()
	if got := awaitBeginRPC(t, done); got.err == nil {
		t.Fatal("canceled snapshot returned a plan")
	}
	assertBeginDrained(t, f.server)
	if len(f.server.cleanupSlots) != 0 || leases.calls.Load() != 0 {
		t.Fatal("canceled snapshot leaked permit or reached Acquire")
	}
	resume()
	r, err := file.call(t.Context(), "direct.begin", request{Size: 1})
	if err != nil || r.Direct == nil {
		t.Fatalf("snapshot cancellation did not return capacity: %v", err)
	}
	abortCleanupPlan(t, file, *r.Direct)
}

type beginFailCloseFile struct {
	*failingCloseFile
	externalFile
}

func TestDirectBeginLateAcquireOwnsCleanup(t *testing.T) {
	for _, action := range []string{"cancel", "file-close", "session-close", "failed-session-close", "acquire-error", "expired"} {
		t.Run(action, func(t *testing.T) {
			leases := newBeginBlockedLeases(false)
			leases.expired.Store(action == "expired")
			if action == "acquire-error" {
				leases.acquireErr = errors.New("injected begin Acquire failure")
			}
			f := beginFixture(t, leases, 1)
			file, other := beginFile(t, f.client, "begin-late"), beginFile(t, f.peer, "begin-late-reuse")
			var failed *failingCloseFile
			if action == "failed-session-close" {
				f.server.mu.Lock()
				shared := f.server.files[file.Inode()]
				failed = &failingCloseFile{DataFile: shared.file}
				failed.fail.Store(true)
				shared.file = &beginFailCloseFile{failingCloseFile: failed, externalFile: shared.file.(externalFile)}
				f.server.mu.Unlock()
				defer failed.fail.Store(false)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			leases.armed.Store(true)
			done := startBeginRPC(ctx, file, "direct.begin", request{Size: 1})
			req := awaitBeginAcquire(t, leases)
			switch action {
			case "cancel":
				cancel()
				serverContext := <-leases.contexts
				select {
				case <-serverContext.Done():
				case <-time.After(time.Second):
					t.Fatal("cancellation did not reach durable Acquire before its late result")
				}
			case "file-close":
				if _, err := file.call(t.Context(), "file.close_local", request{}); err != nil {
					t.Fatal(err)
				}
				if _, err := f.peer.OpenData(t.Context(), file.Inode()); err != nil {
					t.Fatal(err)
				}
			case "session-close", "failed-session-close":
				_, err := f.client.call(t.Context(), "session.close", request{})
				if (action == "failed-session-close") != (err != nil) {
					t.Fatalf("session close failure boundary: %v", err)
				}
			}
			if _, err := other.call(t.Context(), "direct.begin", request{Size: 1}); !errors.Is(err, syscall.EAGAIN) {
				t.Fatalf("late Acquire lost its pending capacity: %v", err)
			}
			leases.resumeAcquire()
			got := awaitBeginRPC(t, done)
			if got.err == nil || got.reply.Direct != nil {
				t.Fatalf("revoked/failed begin published a late plan: %v", got.err)
			}
			if action == "expired" && !errors.Is(got.err, syscall.ESTALE) {
				t.Fatalf("expired acquired record did not reject stale: %v", got.err)
			}
			assertBeginDrained(t, f.server)
			if action != "acquire-error" {
				call := nextCleanupBatch(t, leases.cleanupBatchLeases)
				if len(call.records) != 1 || call.records[0].ID != req.ID || call.records[0].FileID != req.FileID || call.records[0].SessionID != req.SessionID || call.records[0].HandleID != req.HandleID || call.records[0].Epoch == 0 {
					t.Fatal("late Acquire lost or altered its exact cleanup identity")
				}
				waitCleanupTasks(t, f.server)
			}
			if len(f.server.cleanupSlots) != 0 || leases.scalars.Load() != 0 {
				t.Fatal("failed/late begin leaked cleanup capacity")
			}
			select {
			case <-leases.cleanupBatchLeases.calls:
				t.Fatal("a failed begin queued durable cleanup more than once")
			default:
			}
			leases.expired.Store(false)
			leases.controlMu.Lock()
			leases.acquireErr = nil
			leases.controlMu.Unlock()
			r, err := other.call(t.Context(), "direct.begin", request{Size: 1})
			if err != nil || r.Direct == nil {
				t.Fatalf("failure did not return MaxPlans/cleanup capacity: %v", err)
			}
			abortCleanupPlan(t, other, *r.Direct)
		})
	}
}

func TestDirectBeginQuiesceWaitsForCleanupOwnershipTransfer(t *testing.T) {
	leases := newBeginBlockedLeases(true)
	f := beginFixture(t, leases, 1)
	file, other := beginFile(t, f.client, "begin-quiesce"), beginFile(t, f.peer, "begin-quiesce-other")
	leases.armed.Store(true)
	done := startBeginRPC(t.Context(), file, "direct.begin", request{Size: 1, GrantFormat: 999})
	awaitBeginAcquire(t, leases)
	capture, finish := make(chan struct{}), make(chan struct{})
	var once sync.Once
	resume := func() { once.Do(func() { close(finish) }) }
	defer resume()
	quiesced := make(chan error, 1)
	go func() {
		quiesced <- f.server.Quiesce(t.Context(), func() error { close(capture); <-finish; return nil })
	}()
	awaitBeginState(t, f.server, func() bool { return f.server.quiescing })
	select {
	case <-capture:
		t.Fatal("Quiesce passed an in-flight Acquire owner")
	default:
	}
	if _, err := other.call(t.Context(), "direct.begin", request{Size: 1}); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("Quiesce admitted a new begin: %v", err)
	}
	leases.resumeAcquire()
	if got := awaitBeginRPC(t, done); !errors.Is(got.err, syscall.EPROTONOSUPPORT) {
		t.Fatalf("post-Acquire cleanup failure: %v", got.err)
	}
	nextCleanupBatch(t, leases.cleanupBatchLeases)
	select {
	case <-capture:
	case <-time.After(3 * time.Second):
		t.Fatal("Quiesce failed to observe durable-cleanup ownership transfer")
	}
	// The existing release worker is best effort and independent of the
	// mutation barrier. Capture must not claim ReleaseBatch has completed.
	if len(f.server.cleanupSlots) != 1 {
		t.Fatal("blocked cleanup did not retain its pre-Acquire permit")
	}
	resume()
	if err := <-quiesced; err != nil {
		t.Fatal(err)
	}
	leases.resume()
	waitCleanupTasks(t, f.server)
	assertBeginDrained(t, f.server)
}

func TestDirectBeginServerCloseJoinsLateAcquireBeforeCleanupSeal(t *testing.T) {
	leases := newBeginBlockedLeases(true)
	f := beginFixture(t, leases, 1)
	file := beginFile(t, f.client, "begin-close")
	leases.armed.Store(true)
	done := startBeginRPC(t.Context(), file, "direct.begin", request{Size: 1})
	req := awaitBeginAcquire(t, leases)
	closeAttempt := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		defer cancel()
		return f.server.Close(ctx)
	}
	if err := closeAttempt(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close did not wait for late Acquire handler: %v", err)
	}
	serverContext := <-leases.contexts
	select {
	case <-serverContext.Done():
	case <-time.After(time.Second):
		t.Fatal("shutdown did not cancel the retained Acquire owner")
	}
	f.server.mu.Lock()
	sealed, waiting, pending := f.server.cleanupSealed, f.server.releaseDone != nil, f.server.pendingBegins
	f.server.mu.Unlock()
	if sealed || waiting || pending != 1 {
		t.Fatal("Close sealed/started cleanup Wait before the Acquire owner joined")
	}
	leases.resumeAcquire()
	if got := awaitBeginRPC(t, done); got.err == nil {
		t.Fatal("shutdown begin returned a late plan")
	}
	call := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(call.records) != 1 || call.records[0].ID != req.ID {
		t.Fatal("shutdown lost late Acquire cleanup")
	}
	if err := closeAttempt(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close did not wait for transferred cleanup: %v", err)
	}
	leases.resume()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := f.server.Close(ctx); err != nil {
		t.Fatalf("fresh Close did not finish after cleanup: %v", err)
	}
	if len(f.server.cleanupSlots) != 0 || leases.scalars.Load() != 0 {
		t.Fatal("Close leaked a late-acquired cleanup permit")
	}
}

func TestDirectBeginReadSigningReleasesLocksAndCleansFailure(t *testing.T) {
	for _, outcome := range []string{"success", "failure", "cancel"} {
		t.Run(outcome, func(t *testing.T) {
			leases := newBeginBlockedLeases(false)
			var armed atomic.Bool
			entered, release := make(chan struct{}), make(chan struct{})
			signingContext := make(chan context.Context, 1)
			var once sync.Once
			resume := func() { once.Do(func() { close(release) }) }
			defer resume()
			f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
				cfg.Leases, cfg.MaxPlans = leases, 1
				authority := cfg.Authority
				cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
					if grant.Operation == string(clusterdata.Read) && armed.Swap(false) {
						signingContext <- ctx
						close(entered)
						// A late signer cannot install a canceled plan.
						<-release
						if outcome == "failure" {
							return cluster.Credentials{}, errors.New("injected begin read signing failure")
						}
					}
					return authority.Issue(principal, grant)
				}
			}, "raw")
			t.Cleanup(leases.resume)
			t.Cleanup(leases.resumeAcquire)
			file, other := beginFile(t, f.client, "begin-signing"), beginFile(t, f.peer, "begin-signing-other")
			seedBeginData(t, f, file, []byte("preimage"))
			waitCleanupTasks(t, f.server)
			for len(leases.cleanupBatchLeases.calls) != 0 {
				<-leases.cleanupBatchLeases.calls
			}
			armed.Store(true)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := startBeginRPC(ctx, file, "direct.begin", request{Offset: 1, Size: 1, GrantFormat: directGrantFormat})
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("partial-window begin did not reach real read grant signing")
			}
			serverContext := <-signingContext
			probeCtx, cancelProbe := context.WithTimeout(t.Context(), time.Second)
			defer cancelProbe()
			if _, err := f.peer.GetAttr(probeCtx, other.Inode()); err != nil {
				t.Fatalf("unrelated GetAttr blocked by begin signer: %v", err)
			}
			f.server.mu.Lock()
			shared := f.server.files[file.Inode()]
			if !shared.mu.TryLock() {
				t.Error("read grant signing retained the inode mutex")
			} else {
				shared.mu.Unlock()
			}
			if f.server.pendingBegins != 1 || f.server.mutationOps != 1 || len(f.server.cleanupSlots) != 1 {
				t.Error("signing lost bounded pending ownership")
			}
			f.server.mu.Unlock()
			if outcome == "cancel" {
				cancel()
				select {
				case <-serverContext.Done():
				case <-time.After(time.Second):
					t.Fatal("RPC cancellation did not reach the blocked signer")
				}
			}
			resume()
			got := awaitBeginRPC(t, done)
			armed.Store(false)
			assertBeginDrained(t, f.server)
			if outcome == "success" {
				if got.err != nil || got.reply.Direct == nil || len(got.reply.Direct.Leaves) == 0 {
					t.Fatalf("signed begin: plan=%t err=%v", got.reply.Direct != nil, got.err)
				}
				abortCleanupPlan(t, file, *got.reply.Direct)
			} else if got.err == nil || got.reply.Direct != nil {
				t.Fatalf("failed/canceled signer published a plan: %v", got.err)
			}
			nextCleanupBatch(t, leases.cleanupBatchLeases)
			waitCleanupTasks(t, f.server)
			r, err := other.call(t.Context(), "direct.begin", request{Size: 1})
			if err != nil || r.Direct == nil {
				t.Fatalf("signing failure did not return capacity: %v", err)
			}
			abortCleanupPlan(t, other, *r.Direct)
		})
	}
}
