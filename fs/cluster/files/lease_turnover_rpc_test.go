package files

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

func turnoverFixture(t *testing.T, maxPlans int, leases *cleanupBatchLeases, acquire LeaseAcquireAfterRelease) *directFixture {
	t.Helper()
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Leases, cfg.MaxPlans, cfg.RequireDurableLeases, cfg.AcquireAfterRelease = leases, maxPlans, true, acquire
	}, "raw")
	t.Cleanup(leases.resume)
	return f
}

func TestLeaseTurnoverConfigurationRejectsMissingDurableBatchContract(t *testing.T) {
	f := cleanupFixture(t, 1, newCleanupBatchLeases(false))
	for _, missing := range []string{"durable", "batch", "leases"} {
		t.Run(missing, func(t *testing.T) {
			cfg := f.server.cfg
			cfg.RequireDurableLeases = true
			cfg.AcquireAfterRelease = func(context.Context, writerlease.Request, []writerlease.Record) (writerlease.Record, error) {
				return writerlease.Record{}, nil
			}
			switch missing {
			case "durable":
				cfg.RequireDurableLeases = false
			case "batch":
				cfg.Leases = newTestWriterLeases()
			case "leases":
				cfg.Leases = (*cleanupBatchLeases)(nil)
			}
			if server, err := NewServer(cfg); err == nil {
				_ = server.Close(t.Context())
				t.Fatal("combined acquisition accepted a missing durable/batch contract")
			}
		})
	}
}

// The real weighted Authority, native namespace/placement FSM, authenticated
// Files control RPC and RF3 HTTP fixture show the old exact token and new
// grant actually share one original-format command. This is local mechanism
// evidence, not a throughput, cross-host or power-loss qualification.
func TestLeaseTurnoverRealAuthorityOneCommandAndReadback(t *testing.T) {
	f := newPublishCommitAdmissionFixtureConfigured(t, nil, func(cfg *ServerConfig, _ *authority.Authority) {
		cfg.RequireDurableLeases = true
		cfg.AcquireAfterRelease = cfg.Leases.(*writerlease.Manager).AcquireAfterRelease
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	first := beginFile(t, f.files.client, "completed-rf3")
	second := beginFile(t, f.files.client, "next-grant")
	payload := bytes.Repeat([]byte("exact release then acquire\n"), 200)
	if n, err := first.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("RF3 write n=%d err=%v", n, err)
	}
	batch := waitTurnoverPending(t, f.files.server.leaseTurnover)
	if len(batch.records) != 1 {
		t.Fatalf("completed plan token count=%d", len(batch.records))
	}
	old := batch.records[0]
	if err := f.leases.Validate(ctx, old); err != nil {
		t.Fatalf("cleanup ran independently before a borrower: %v", err)
	}
	before := f.authority.Status().Last
	begin, err := second.call(ctx, "direct.begin", request{Size: 1})
	if err != nil || begin.Direct == nil {
		t.Fatalf("combined begin: %+v %v", begin, err)
	}
	after := f.authority.Status().Last
	if after != before+1 {
		t.Fatalf("cleanup+acquire commands=%d want=1", after-before)
	}
	if err := f.leases.Validate(ctx, old); !errors.Is(err, writerlease.ErrStale) {
		t.Fatalf("combined command retained old token: %v", err)
	}
	f.files.server.mu.Lock()
	current := *f.files.server.leases[begin.Direct.ID].durable
	f.files.server.mu.Unlock()
	if err := f.leases.Validate(ctx, current); err != nil {
		t.Fatalf("new grant missing after successful command: %v", err)
	}
	got := make([]byte, len(payload))
	if n, err := first.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
		t.Fatalf("RF3 full readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, payload))
	}
	abortCleanupPlan(t, second, *begin.Direct)
	f.files.server.flushLeaseCleanup()
	waitCleanupTasks(t, f.files.server)
	if len(f.files.server.cleanupSlots) != 0 {
		t.Fatal("combined command leaked a cleanup permit")
	}
}

func TestLeaseTurnoverRealRPCCapacityFlushesWithoutNewPermit(t *testing.T) {
	leases := newCleanupBatchLeases(false)
	var combined atomic.Int32
	f := turnoverFixture(t, 1, leases, func(context.Context, writerlease.Request, []writerlease.Record) (writerlease.Record, error) {
		combined.Add(1)
		return writerlease.Record{}, nil
	})
	first, plan := beginCleanupPlan(t, f, "full-old")
	second := beginFile(t, f.client, "full-new")
	abortCleanupPlan(t, first, plan)
	waitTurnoverPending(t, f.server.leaseTurnover)
	if _, err := second.call(t.Context(), "direct.begin", request{Size: 1}); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("full cleanup permit budget = %v", err)
	}
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 1 || call.records[0].ID != plan.ID {
		t.Fatal("capacity flush lost the exact old cleanup token")
	}
	waitCleanupTasks(t, f.server)
	begin, err := second.call(t.Context(), "direct.begin", request{Size: 1})
	if err != nil || begin.Direct == nil || combined.Load() != 0 {
		t.Fatalf("capacity did not recover scalar admission: %v combined=%d", err, combined.Load())
	}
	abortCleanupPlan(t, second, *begin.Direct)
	f.server.flushLeaseCleanup()
	nextCleanupBatch(t, leases)
	waitCleanupTasks(t, f.server)
}

func TestLeaseTurnoverRealRPCUnknownRetainsNewExactToken(t *testing.T) {
	leases := newCleanupBatchLeases(false)
	var old, planned writerlease.Record
	var combined atomic.Int32
	f := turnoverFixture(t, 2, leases, func(ctx context.Context, req writerlease.Request, records []writerlease.Record) (writerlease.Record, error) {
		combined.Add(1)
		old = records[0]
		// Simulate a committed command whose response was lost. The real kernel
		// unknown+exact-token journal behavior has separate consensus tests.
		if err := leases.testWriterLeases.Release(ctx, old.ID, old.Epoch); err != nil {
			return writerlease.Record{}, err
		}
		var err error
		planned, err = leases.testWriterLeases.Acquire(ctx, req)
		if err != nil {
			return writerlease.Record{}, err
		}
		return planned, authority.ErrIndeterminate
	})
	first, plan := beginCleanupPlan(t, f, "unknown-old")
	second := beginFile(t, f.client, "unknown-new")
	abortCleanupPlan(t, first, plan)
	waitTurnoverPending(t, f.server.leaseTurnover)
	if _, err := second.call(t.Context(), "direct.begin", request{Size: 1}); err == nil {
		t.Fatal("unknown outcome became successful RPC")
	}
	assertBeginDrained(t, f.server)
	batch := waitTurnoverPending(t, f.server.leaseTurnover)
	if len(batch.records) != 1 || batch.records[0] != planned || old.ID != plan.ID || combined.Load() != 1 {
		t.Fatalf("unknown token ownership: batch=%+v old=%+v new=%+v count=%d", batch.records, old, planned, combined.Load())
	}
	f.server.flushLeaseCleanup()
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 1 || call.records[0] != planned {
		t.Fatal("unknown replayed the old batch or lost the exact planned new token")
	}
	waitCleanupTasks(t, f.server)
	if len(f.server.cleanupSlots) != 0 {
		t.Fatal("unknown result leaked cleanup permits")
	}
	leases.controlMu.Lock()
	count := leases.batchCount
	leases.controlMu.Unlock()
	if count != 1 {
		t.Fatalf("unknown replayed old cleanup: %d", count)
	}
}

func TestLeaseTurnoverRealRPCPanicReturnsOwnersWithoutReplay(t *testing.T) {
	leases := newCleanupBatchLeases(false)
	var combined atomic.Int32
	f := turnoverFixture(t, 2, leases, func(context.Context, writerlease.Request, []writerlease.Record) (writerlease.Record, error) {
		combined.Add(1)
		panic("unknown Authority callback outcome")
	})
	first, plan := beginCleanupPlan(t, f, "panic-old")
	second := beginFile(t, f.client, "panic-new")
	abortCleanupPlan(t, first, plan)
	waitTurnoverPending(t, f.server.leaseTurnover)
	if _, err := second.call(t.Context(), "direct.begin", request{Size: 1}); err == nil {
		t.Fatal("callback panic became successful RPC")
	}
	assertBeginDrained(t, f.server)
	waitCleanupTasks(t, f.server)
	if len(f.server.cleanupSlots) != 0 || combined.Load() != 1 {
		t.Fatal("callback panic leaked or duplicated pending owners/cleanup permits")
	}
	select {
	case <-leases.calls:
		t.Fatal("panic implicitly replayed cleanup with an unknown outcome")
	default:
	}
}

func TestLeaseTurnoverRealRPCCancelReturnsOnlyNewPermit(t *testing.T) {
	leases := newCleanupBatchLeases(true)
	entered := make(chan struct{})
	f := turnoverFixture(t, 2, leases, func(ctx context.Context, _ writerlease.Request, _ []writerlease.Record) (writerlease.Record, error) {
		close(entered)
		<-ctx.Done()
		return writerlease.Record{}, ctx.Err()
	})
	first, plan := beginCleanupPlan(t, f, "cancel-old")
	second := beginFile(t, f.client, "cancel-new")
	abortCleanupPlan(t, first, plan)
	waitTurnoverPending(t, f.server.leaseTurnover)
	caller, cancel := context.WithCancel(t.Context())
	done := startBeginRPC(caller, second, "direct.begin", request{Size: 1})
	<-entered
	cancel()
	if result := awaitBeginRPC(t, done); !errors.Is(result.err, context.Canceled) {
		t.Fatalf("canceled borrower: %v", result.err)
	}
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 1 || call.records[0].ID != plan.ID || time.Until(call.deadline) < 3*time.Second {
		t.Fatal("canceled new caller changed old independent cleanup budget/token")
	}
	assertBeginDrained(t, f.server)
	if len(f.server.cleanupSlots) != 1 {
		t.Fatal("new canceled caller retained its permit or released still-used old permit")
	}
	leases.resume()
	waitCleanupTasks(t, f.server)
	if len(f.server.cleanupSlots) != 0 {
		t.Fatal("independent cleanup completion leaked its original permit")
	}
}

func TestLeaseTurnoverRealRPCCloseJoinsBorrowBeforeSeal(t *testing.T) {
	leases := newCleanupBatchLeases(false)
	entered, canceled, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	resume := func() { once.Do(func() { close(finish) }) }
	defer resume()
	var planned writerlease.Record
	f := turnoverFixture(t, 2, leases, func(ctx context.Context, req writerlease.Request, records []writerlease.Record) (writerlease.Record, error) {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-finish
		// The callback retains ownership through its return, even after Close
		// canceled its context. No close may retire storage before this point.
		if err := leases.testWriterLeases.Release(context.WithoutCancel(ctx), records[0].ID, records[0].Epoch); err != nil {
			return writerlease.Record{}, err
		}
		var err error
		planned, err = leases.testWriterLeases.Acquire(context.WithoutCancel(ctx), req)
		if err != nil {
			return writerlease.Record{}, err
		}
		return planned, authority.ErrIndeterminate
	})
	first, plan := beginCleanupPlan(t, f, "close-old")
	second := beginFile(t, f.client, "close-new")
	abortCleanupPlan(t, first, plan)
	waitTurnoverPending(t, f.server.leaseTurnover)
	done := startBeginRPC(t.Context(), second, "direct.begin", request{Size: 1})
	<-entered
	closeCtx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	err := f.server.Close(closeCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close did not wait for borrowed callback: %v", err)
	}
	<-canceled
	f.server.mu.Lock()
	sealed, pending, storage := f.server.cleanupSealed, f.server.pendingBegins, len(f.server.files)
	f.server.mu.Unlock()
	if sealed || pending != 1 || storage == 0 || len(f.server.cleanupSlots) != 2 {
		t.Fatal("Close retired borrower ownership, cleanup queue or storage before join")
	}
	resume()
	if result := awaitBeginRPC(t, done); result.err == nil {
		t.Fatal("Close exposed a late successful plan")
	}
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	if err := f.server.Close(ctx); err != nil {
		t.Fatal(err)
	}
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 1 || call.records[0] != planned || len(f.server.cleanupSlots) != 0 {
		t.Fatal("Close lost late planned token or replayed consumed old token")
	}
}

func TestLeaseTurnoverRealRPCQuiesceProofWaitsForBorrow(t *testing.T) {
	leases := newCleanupBatchLeases(false)
	entered, finish := make(chan struct{}), make(chan struct{})
	var once sync.Once
	resume := func() { once.Do(func() { close(finish) }) }
	defer resume()
	f := turnoverFixture(t, 2, leases, func(ctx context.Context, req writerlease.Request, records []writerlease.Record) (writerlease.Record, error) {
		close(entered)
		<-finish
		if err := leases.testWriterLeases.Release(ctx, records[0].ID, records[0].Epoch); err != nil {
			return writerlease.Record{}, err
		}
		return leases.testWriterLeases.Acquire(ctx, req)
	})
	first, plan := beginCleanupPlan(t, f, "quiesce-old")
	second := beginFile(t, f.client, "quiesce-borrow")
	third := beginFile(t, f.client, "quiesce-denied")
	abortCleanupPlan(t, first, plan)
	waitTurnoverPending(t, f.server.leaseTurnover)
	begin := startBeginRPC(t.Context(), second, "direct.begin", request{Size: 1})
	<-entered
	captured := make(chan QuiesceProof, 1)
	quiesced := make(chan error, 1)
	go func() {
		quiesced <- f.server.Quiesce(t.Context(), func() error {
			proof, err := f.server.QuiesceProof()
			captured <- proof
			return err
		})
	}()
	awaitBeginState(t, f.server, func() bool { return f.server.quiescing })
	if _, err := f.server.QuiesceProof(); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("proof ignored borrowed Acquire mutation pin: %v", err)
	}
	if _, err := third.call(t.Context(), "direct.begin", request{Size: 1}); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("quiesce admitted new Acquire: %v", err)
	}
	select {
	case <-captured:
		t.Fatal("Quiesce captured while exact tokens were borrowed")
	default:
	}
	resume()
	result := awaitBeginRPC(t, begin)
	if result.err != nil || result.reply.Direct == nil {
		t.Fatalf("already admitted borrower did not finish before capture: %v", result.err)
	}
	if err := <-quiesced; err != nil {
		t.Fatal(err)
	}
	proof := <-captured
	if len(proof.Namespaces) != 1 || proof.Namespaces[0].MutationOps != 0 {
		t.Fatalf("invalid drained proof: %+v", proof)
	}
	abortCleanupPlan(t, second, *result.reply.Direct)
	f.server.flushLeaseCleanup()
	nextCleanupBatch(t, leases)
	waitCleanupTasks(t, f.server)
}
