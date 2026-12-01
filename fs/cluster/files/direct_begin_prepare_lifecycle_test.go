package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

// These tests use the real authenticated control transport, core and placement
// DB. The controllable lease surface proves local ownership, not consensus.
func newBeginPrepareLifecycleFixture(t *testing.T, leases *beginBlockedLeases, gate func(context.Context) error) (*directFixture, *prepareBlockingSigner) {
	t.Helper()
	signer := &prepareBlockingSigner{entered: make(chan []cluster.Grant, 16), release: make(chan struct{}), ignoreCtx: true, signBeforeWait: true}
	f := newDirectFixtureConfigs(t, false, func(cfg *ServerConfig) {
		signer.authority = cfg.Authority
		cfg.Leases, cfg.MaxPlans, cfg.Gate, cfg.IssueBatch = leases, 1, gate, signer.issue
	}, func(cfg *clusterstore.Config) {
		// Reusing the descriptor must remain possible after an unpublished
		// Prepare is discarded; a leaked reservation exhausts this budget.
		cfg.MaxListEntries = 1
	}, "raw")
	t.Cleanup(leases.resume)
	t.Cleanup(leases.resumeAcquire)
	t.Cleanup(signer.resume)
	if !f.client.info.BeginPrepare {
		t.Fatal("fixed/raw fixture did not negotiate begin+prepare")
	}
	return f, signer
}

func beginPrepareLifecycleRequest(t *testing.T, body []byte) request {
	t.Helper()
	q := prepareRequest(t, directPlan{}, body)
	q.Size, q.GrantFormat = int64(len(body)), directGrantFormat
	return q
}

func beginPrepareLifecycleLease(t *testing.T, server *Server) *writeLease {
	t.Helper()
	server.mu.Lock()
	defer server.mu.Unlock()
	if len(server.leases) != 1 {
		t.Fatalf("installed begin leases=%d, want one", len(server.leases))
	}
	for _, lease := range server.leases {
		return lease
	}
	return nil
}

func requireBeginPrepareLifecycleCleanup(t *testing.T, server *Server, leases *beginBlockedLeases, record writerlease.Record) {
	t.Helper()
	assertBeginDrained(t, server)
	call := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(call.records) != 1 || call.records[0] != record {
		t.Fatalf("cleanup did not retain the exact acquired identity: got=%+v want=%+v", call.records, record)
	}
	waitCleanupTasks(t, server)
	server.mu.Lock()
	remaining := len(server.leases)
	server.mu.Unlock()
	if remaining != 0 || len(server.cleanupSlots) != 0 || leases.scalars.Load() != 0 {
		t.Fatalf("cleanup ownership leaked: leases=%d permits=%d scalar releases=%d", remaining, len(server.cleanupSlots), leases.scalars.Load())
	}
	select {
	case <-leases.cleanupBatchLeases.calls:
		t.Fatal("combined operation handed its durable record to cleanup twice")
	default:
	}
}

func TestDirectBeginPrepareQuiesceWaitsAcrossSecondGate(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	var armed atomic.Bool
	var gates atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	resume := func() { once.Do(func() { close(release) }) }
	f, _ := newBeginPrepareLifecycleFixture(t, leases, func(ctx context.Context) error {
		if armed.Load() && gates.Add(1) == 2 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	t.Cleanup(resume)
	file := beginFile(t, f.client, "begin-prepare-gate-quiesce")
	body := []byte("second fresh gate still owns the combined mutation")
	armed.Store(true)
	done := startBeginRPC(t.Context(), file, "direct.begin_prepare", beginPrepareLifecycleRequest(t, body))
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("begin+prepare did not perform its second fresh Gate")
	}
	l := beginPrepareLifecycleLease(t, f.server)
	if l.durable == nil {
		t.Fatal("second Gate was reached without the durable begin record")
	}
	record := *l.durable
	captured := make(chan struct{})
	quiesced := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() {
		quiesced <- f.server.Quiesce(ctx, func() error {
			close(captured)
			f.server.mu.Lock()
			defer f.server.mu.Unlock()
			if f.server.mutationOps != 0 || len(f.server.leases) != 0 || l.pendingObjects != 0 {
				return fmt.Errorf("capture crossed combined cleanup: mutations=%d leases=%d pending=%d", f.server.mutationOps, len(f.server.leases), l.pendingObjects)
			}
			return nil
		})
	}()
	awaitBeginState(t, f.server, func() bool { return f.server.quiescing })
	select {
	case <-captured:
		t.Fatal("Quiesce captured between begin installation and prepare admission")
	default:
	}
	resume()
	result := awaitBeginRPC(t, done)
	if !errors.Is(result.err, syscall.EBUSY) || result.reply.Direct != nil || result.reply.Object != nil {
		t.Fatalf("quiescing prepare published a plan: reply=%+v err=%v", result.reply, result.err)
	}
	select {
	case err := <-quiesced:
		if err != nil {
			t.Fatalf("Quiesce after combined cleanup: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Quiesce did not drain the combined owner")
	}
	if got := gates.Load(); got != 2 {
		t.Fatalf("fresh Gate calls=%d, want two", got)
	}
	requireBeginPrepareLifecycleCleanup(t, f.server, leases, record)
}

func TestDirectBeginPrepareCanceledLateSignerReleasesBothOwners(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	var armed atomic.Bool
	serverContexts := make(chan context.Context, 1)
	f, signer := newBeginPrepareLifecycleFixture(t, leases, func(ctx context.Context) error {
		if armed.Load() {
			select {
			case serverContexts <- ctx:
			default:
			}
		}
		return nil
	})
	file := beginFile(t, f.client, "begin-prepare-cancel")
	body := []byte("valid tickets returned after request cancellation")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	armed.Store(true)
	signer.armed.Store(true)
	done := startBeginRPC(ctx, file, "direct.begin_prepare", beginPrepareLifecycleRequest(t, body))
	waitPrepareEntered(t, signer)
	l := beginPrepareLifecycleLease(t, f.server)
	record := *l.durable
	serverContext := <-serverContexts
	cancel()
	select {
	case <-serverContext.Done():
	case <-time.After(time.Second):
		t.Fatal("client cancellation did not reach the retained combined owner")
	}
	f.server.mu.Lock()
	if l.pendingObjects != 1 || len(l.objects) != 0 || f.server.mutationOps == 0 {
		t.Error("cancellation abandoned the private prepare before its late signer joined")
	}
	f.server.mu.Unlock()
	signer.resume()
	result := awaitBeginRPC(t, done)
	if result.err == nil || result.reply.Direct != nil || result.reply.Object != nil {
		t.Fatalf("canceled combined RPC delivered late plans: reply=%+v err=%v", result.reply, result.err)
	}
	requireBeginPrepareLifecycleCleanup(t, f.server, leases, record)
	signer.armed.Store(false)
	armed.Store(false)
	r, err := file.call(t.Context(), "direct.begin_prepare", beginPrepareLifecycleRequest(t, body))
	if err != nil || r.BeginPrepareStatus != "prepared" || r.Direct == nil || r.Object == nil {
		t.Fatalf("late signer leaked lease/placement capacity: reply=%+v err=%v", r, err)
	}
	abortCleanupPlan(t, file, *r.Direct)
	waitCleanupTasks(t, f.server)
}

func TestDirectBeginPrepareCloseJoinsLateSignerBeforeCleanupSeal(t *testing.T) {
	leases := newBeginBlockedLeases(true)
	f, signer := newBeginPrepareLifecycleFixture(t, leases, nil)
	file := beginFile(t, f.client, "begin-prepare-close")
	body := []byte("Close joins the private prepared object and installed lease")
	signer.armed.Store(true)
	done := startBeginRPC(t.Context(), file, "direct.begin_prepare", beginPrepareLifecycleRequest(t, body))
	waitPrepareEntered(t, signer)
	l := beginPrepareLifecycleLease(t, f.server)
	record := *l.durable
	f.server.mu.Lock()
	tracked := &closeReleaseTrackedFile{DataFile: l.file.file, externalFile: l.file.file.(externalFile)}
	l.file.file = tracked
	f.server.mu.Unlock()
	closeAttempt := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 35*time.Millisecond)
		defer cancel()
		return f.server.Close(ctx)
	}
	if err := closeAttempt(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close did not join the non-cooperative combined signer: %v", err)
	}
	f.server.mu.Lock()
	sealed, waiting := f.server.cleanupSealed, f.server.releaseDone != nil
	pending, mutations, objects := l.pendingObjects, f.server.mutationOps, len(l.objects)
	f.server.mu.Unlock()
	if sealed || waiting || pending != 1 || mutations == 0 || objects != 0 || tracked.calls.Load() != 0 {
		t.Fatalf("Close passed the retained owner: sealed=%t waiting=%t pending=%d mutations=%d objects=%d closes=%d", sealed, waiting, pending, mutations, objects, tracked.calls.Load())
	}
	signer.resume()
	result := awaitBeginRPC(t, done)
	if result.err == nil || result.reply.Direct != nil || result.reply.Object != nil {
		t.Fatalf("Close delivered late combined plans: reply=%+v err=%v", result.reply, result.err)
	}
	assertBeginDrained(t, f.server)
	call := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(call.records) != 1 || call.records[0] != record {
		t.Fatalf("Close lost the installed exact durable lease: got=%+v want=%+v", call.records, record)
	}
	if err := closeAttempt(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close did not wait for transferred durable cleanup: %v", err)
	}
	leases.resume()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := f.server.Close(ctx); err != nil {
		t.Fatalf("Close retry after both owners joined: %v", err)
	}
	if tracked.calls.Load() != 1 || len(f.server.cleanupSlots) != 0 || leases.scalars.Load() != 0 {
		t.Fatalf("Close retained ownership: closes=%d permits=%d scalar releases=%d", tracked.calls.Load(), len(f.server.cleanupSlots), leases.scalars.Load())
	}
	f.server.mu.Lock()
	defer f.server.mu.Unlock()
	if len(f.server.leases) != 0 || len(l.objects) != 0 || l.pendingObjects != 0 {
		t.Fatalf("Close retained a combined plan: leases=%d objects=%d pending=%d", len(f.server.leases), len(l.objects), l.pendingObjects)
	}
}

func TestDirectBeginPrepareAcquireErrorDoesNotReplay(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	leases.acquireErr = syscall.EAGAIN
	f, _ := newBeginPrepareLifecycleFixture(t, leases, nil)
	client, calls := newBeginPrepareClient(t, f, nil)
	file := beginFile(t, client, "begin-prepare-acquire-error")
	calls.reset()
	leases.armed.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		n, err := file.WriteAt(ctx, []byte("Acquire errors are not a confirmed pre-Acquire busy result"), 0)
		if n != 0 {
			err = fmt.Errorf("failed combined write returned %d bytes: %w", n, err)
		}
		done <- err
	}()
	awaitBeginAcquire(t, leases)
	leases.resumeAcquire()
	select {
	case err := <-done:
		if !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("Acquire EAGAIN result: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client replayed an ambiguous Acquire error")
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
	assertBeginDrained(t, f.server)
	if leases.calls.Load() != 1 || len(f.server.cleanupSlots) != 0 {
		t.Fatalf("Acquire error replayed or retained capacity: calls=%d permits=%d", leases.calls.Load(), len(f.server.cleanupSlots))
	}
}

func TestDirectBeginPrepareCanceledLateAcquireReturnsExactRecord(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	f, _ := newBeginPrepareLifecycleFixture(t, leases, nil)
	client, calls := newBeginPrepareClient(t, f, nil)
	file := beginFile(t, client, "begin-prepare-acquire-cancel")
	calls.reset()
	leases.armed.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := file.WriteAt(ctx, []byte("late acquired lease still has one owner"), 0)
		done <- err
	}()
	req := awaitBeginAcquire(t, leases)
	serverContext := <-leases.contexts
	cancel()
	select {
	case <-serverContext.Done():
	case <-time.After(time.Second):
		t.Fatal("cancellation did not reach the pending Acquire")
	}
	leases.resumeAcquire()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled write accepted a late Acquire")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("canceled write did not return")
	}
	assertBeginDrained(t, f.server)
	call := nextCleanupBatch(t, leases.cleanupBatchLeases)
	if len(call.records) != 1 || call.records[0].ID != req.ID || call.records[0].SessionID != req.SessionID || call.records[0].HandleID != req.HandleID || call.records[0].FileID != req.FileID || call.records[0].Epoch == 0 {
		t.Fatalf("late Acquire lost the exact cleanup identity: request=%+v records=%+v", req, call.records)
	}
	waitCleanupTasks(t, f.server)
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
	if leases.calls.Load() != 1 || len(f.server.cleanupSlots) != 0 || leases.scalars.Load() != 0 {
		t.Fatal("late Acquire replayed or leaked cleanup ownership")
	}
	select {
	case <-leases.cleanupBatchLeases.calls:
		t.Fatal("late Acquire was handed to cleanup more than once")
	default:
	}
}

func TestDirectBeginPrepareLostPreparedACKDoesNotReplay(t *testing.T) {
	leases := newBeginBlockedLeases(false)
	f, _ := newBeginPrepareLifecycleFixture(t, leases, nil)
	client, calls := newBeginPrepareClient(t, f, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if method == "direct.begin_prepare" && err == nil {
			r := result.(reply)
			if r.Errno == 0 && r.BeginPrepareStatus == "prepared" {
				// Discard the actual prepared response only after the production
				// handler has installed both resources. No file commit occurred.
				return nil, cluster.Error(cluster.CodeUnavailable, "injected lost prepared acknowledgement")
			}
		}
		return result, err
	})
	file := beginFile(t, client, "begin-prepare-lost-ack")
	calls.reset()
	if n, err := file.WriteAt(t.Context(), []byte("a lost plan acknowledgement does not authorize replay"), 0); err == nil || n != 0 {
		t.Fatalf("lost prepared ACK write n=%d err=%v", n, err)
	}
	calls.requireDirect(t, map[string]int{"direct.begin_prepare": 1})
	l := beginPrepareLifecycleLease(t, f.server)
	if leases.calls.Load() != 1 || len(l.objects) != 1 || l.pendingObjects != 0 {
		t.Fatal("lost prepared ACK replayed or lost the installed resource owners")
	}
	record := *l.durable
	if err := client.Close(); err != nil {
		t.Fatalf("session close after lost prepared ACK: %v", err)
	}
	requireBeginPrepareLifecycleCleanup(t, f.server, leases, record)
}
