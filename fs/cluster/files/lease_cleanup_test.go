package files

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

type cleanupBatchCall struct {
	records  []writerlease.Record
	deadline time.Time
}

type cleanupBatchLeases struct {
	*testWriterLeases
	controlMu    sync.Mutex
	acquireErr   error
	batchErr     error
	acquires     int
	batchCount   int
	calls        chan cleanupBatchCall
	firstUnblock chan struct{}
	resumeOnce   sync.Once
	scalars      atomic.Int32
}

func newCleanupBatchLeases(blockFirst bool) *cleanupBatchLeases {
	l := &cleanupBatchLeases{testWriterLeases: newTestWriterLeases(), calls: make(chan cleanupBatchCall, 256)}
	if blockFirst {
		l.firstUnblock = make(chan struct{})
	}
	return l
}

func (l *cleanupBatchLeases) resume() {
	l.resumeOnce.Do(func() {
		if l.firstUnblock != nil {
			close(l.firstUnblock)
		}
	})
}

func (l *cleanupBatchLeases) Acquire(ctx context.Context, req writerlease.Request) (writerlease.Record, error) {
	l.controlMu.Lock()
	l.acquires++
	err := l.acquireErr
	l.controlMu.Unlock()
	if err != nil {
		return writerlease.Record{}, err
	}
	return l.testWriterLeases.Acquire(ctx, req)
}

func (l *cleanupBatchLeases) Release(ctx context.Context, id string, epoch uint64) error {
	l.scalars.Add(1)
	return l.testWriterLeases.Release(ctx, id, epoch)
}

func (l *cleanupBatchLeases) ReleaseBatch(ctx context.Context, records []writerlease.Record) error {
	deadline, _ := ctx.Deadline()
	call := cleanupBatchCall{records: append([]writerlease.Record(nil), records...), deadline: deadline}
	l.controlMu.Lock()
	l.batchCount++
	first, err := l.batchCount == 1, l.batchErr
	l.controlMu.Unlock()
	l.calls <- call
	if first && l.firstUnblock != nil {
		select {
		case <-l.firstUnblock:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err != nil {
		return err
	}
	for _, record := range records {
		if err := l.testWriterLeases.Release(ctx, record.ID, record.Epoch); err != nil && !errors.Is(err, writerlease.ErrStale) {
			return err
		}
	}
	return nil
}

func cleanupFixture(t *testing.T, maxPlans int, leases *cleanupBatchLeases) *directFixture {
	t.Helper()
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) { cfg.Leases, cfg.MaxPlans = leases, maxPlans }, "raw")
	t.Cleanup(leases.resume)
	return f
}

func beginCleanupPlan(t *testing.T, f *directFixture, name string) (*File, directPlan) {
	t.Helper()
	file, err := f.client.CreateData(context.Background(), 1, name, 0600)
	if err != nil {
		t.Fatal(err)
	}
	remote := file.(*File)
	begin, err := remote.call(context.Background(), "direct.begin", request{Size: 1})
	if err != nil || begin.Direct == nil {
		t.Fatalf("direct.begin: plan=%t error=%v", begin.Direct != nil, err)
	}
	return remote, *begin.Direct
}

func abortCleanupPlan(t *testing.T, file *File, plan directPlan) {
	t.Helper()
	if _, err := file.call(context.Background(), "direct.abort", request{Lease: plan.ID}); err != nil {
		t.Fatal(err)
	}
}

func nextCleanupBatch(t *testing.T, leases *cleanupBatchLeases) cleanupBatchCall {
	t.Helper()
	select {
	case call := <-leases.calls:
		return call
	case <-time.After(time.Second):
		t.Fatal("cleanup worker did not attempt queued work")
		return cleanupBatchCall{}
	}
}

func waitCleanupTasks(t *testing.T, server *Server) {
	t.Helper()
	done := make(chan struct{})
	go func() { server.releaseWG.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("task drain waited for the long-lived worker")
	}
}

// TestLeaseCleanupCoalescesCreateLeaseArrivalsWithinWindow proves that the
// worker waits its bounded window for two create-with-lease tokens and releases
// them in one ReleaseBatch range. The delay is cleanup-only: both new-file
// reservations were already abandoned and neither caller was waiting.
func TestLeaseCleanupCoalescesCreateLeaseArrivalsWithinWindow(t *testing.T) {
	previous := leaseCleanupWindow
	leaseCleanupWindow = 500 * time.Millisecond
	t.Cleanup(func() { leaseCleanupWindow = previous })
	leases := newCleanupBatchLeases(false)
	f := cleanupFixture(t, 8, leases)
	deadline := time.Now().Add(time.Second)
	f.server.releaseWG.Add(2)
	f.server.cleanupSlots <- struct{}{}
	f.server.cleanupSlots <- struct{}{}
	f.server.cleanupQueue <- leaseCleanup{record: writerlease.Record{ID: "coalesced-first", Epoch: 1}, deadline: deadline, coalesce: true}
	f.server.cleanupQueue <- leaseCleanup{record: writerlease.Record{ID: "coalesced-second", Epoch: 2}, deadline: deadline, coalesce: true}
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 2 {
		t.Fatalf("coalesced cleanup records=%d want=2", len(call.records))
	}
	want := map[string]bool{"coalesced-first": true, "coalesced-second": true}
	for _, record := range call.records {
		if !want[record.ID] {
			t.Fatalf("coalesced cleanup contained unknown record %q", record.ID)
		}
		delete(want, record.ID)
	}
	if len(want) != 0 {
		t.Fatalf("coalesced cleanup lost records: %v", want)
	}
	waitCleanupTasks(t, f.server)
	if len(f.server.cleanupSlots) != 0 {
		t.Fatalf("coalesced cleanup leaked permits: %d", len(f.server.cleanupSlots))
	}
}

// TestLeaseCleanupOrdinaryLeaseDispatchesWithoutWindow keeps rewrite/append
// release latency unchanged: a normal direct lease is not held for the
// create-with-lease coalescing window.
func TestLeaseCleanupOrdinaryLeaseDispatchesWithoutWindow(t *testing.T) {
	previous := leaseCleanupWindow
	leaseCleanupWindow = 500 * time.Millisecond
	t.Cleanup(func() { leaseCleanupWindow = previous })
	leases := newCleanupBatchLeases(false)
	f := cleanupFixture(t, 8, leases)
	file, plan := beginCleanupPlan(t, f, "ordinary")
	started := time.Now()
	abortCleanupPlan(t, file, plan)
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 1 || call.records[0].ID != plan.ID {
		t.Fatalf("ordinary cleanup batch=%+v", call.records)
	}
	if elapsed := time.Since(started); elapsed > 100*time.Millisecond {
		t.Fatalf("ordinary lease release waited %v for the coalescing window", elapsed)
	}
	waitCleanupTasks(t, f.server)
}

// TestLeaseCleanupIdleCreateLeaseDispatchesImmediately keeps a lone create
// writer on the old schedule: the coalescing window is only entered while
// another create still owns a cleanup permit, so there is a sibling release to
// wait for. An adopted create lease must not linger after its acknowledged
// write just because the worker could batch nothing.
func TestLeaseCleanupIdleCreateLeaseDispatchesImmediately(t *testing.T) {
	previous := leaseCleanupWindow
	leaseCleanupWindow = 500 * time.Millisecond
	t.Cleanup(func() { leaseCleanupWindow = previous })
	leases := newCleanupBatchLeases(false)
	s := &Server{cfg: ServerConfig{Leases: leases}, cleanupBatch: leases, cleanupSlots: make(chan struct{}, 4), cleanupQueue: make(chan leaseCleanup, 4), cleanupWorkerDone: make(chan struct{})}
	s.cleanupSlots <- struct{}{}
	go s.runLeaseCleanup()
	started := time.Now()
	s.releaseDurableLeaseMode(writerlease.Record{ID: "lone-create", Epoch: 1}, true, true)
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 1 || call.records[0].ID != "lone-create" {
		t.Fatalf("lone create cleanup batch=%+v", call.records)
	}
	if elapsed := time.Since(started); elapsed > 100*time.Millisecond {
		t.Fatalf("lone create release waited %v for the coalescing window", elapsed)
	}
	close(s.cleanupQueue)
	select {
	case <-s.cleanupWorkerDone:
	case <-time.After(time.Second):
		t.Fatal("worker did not finish")
	}
	waitCleanupTasks(t, s)
	if len(s.cleanupSlots) != 0 {
		t.Fatalf("lone create cleanup leaked its permit: %d", len(s.cleanupSlots))
	}
}

func TestLeaseCleanupBatchRealRPCBudgetAndRenewedExactTokens(t *testing.T) {
	leases := newCleanupBatchLeases(true)
	f := cleanupFixture(t, 3, leases)
	a, pa := beginCleanupPlan(t, f, "inflight")
	abortCleanupPlan(t, a, pa)
	first := nextCleanupBatch(t, leases)
	if len(first.records) != 1 || first.records[0].ID != pa.ID || time.Until(first.deadline) < 4*time.Second {
		t.Fatalf("isolated cleanup was not attempted immediately with its enqueue budget: %+v", first)
	}
	b, pb := beginCleanupPlan(t, f, "queued-renewed")
	c, pc := beginCleanupPlan(t, f, "queued")
	renewed, err := b.call(context.Background(), "direct.renew", request{Lease: pb.ID, LeaseEpoch: pb.LeaseEpoch, LeaseFence: pb.LeaseFence})
	if err != nil || renewed.Direct == nil || renewed.Direct.LeaseEpoch <= pb.LeaseEpoch {
		t.Fatalf("renew: %v", err)
	}
	pb = *renewed.Direct
	leases.mu.Lock()
	wantB, wantC := leases.records[pb.ID], leases.records[pc.ID]
	leases.mu.Unlock()
	other, err := f.client.CreateData(context.Background(), 1, "budget-denied", 0600)
	if err != nil {
		t.Fatal(err)
	}
	checkFull := func() {
		t.Helper()
		leases.controlMu.Lock()
		before := leases.acquires
		leases.controlMu.Unlock()
		if _, err := other.(*File).call(context.Background(), "direct.begin", request{Size: 1}); !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("full cleanup budget admitted Acquire: %v", err)
		}
		leases.controlMu.Lock()
		after := leases.acquires
		leases.controlMu.Unlock()
		if before != after || len(f.server.cleanupSlots) != 3 {
			t.Fatalf("budget check reached Acquire or lost permits: calls=%d/%d permits=%d", before, after, len(f.server.cleanupSlots))
		}
	}
	checkFull() // one in flight plus two active plans
	abortCleanupPlan(t, b, pb)
	abortCleanupPlan(t, c, pc)
	checkFull() // one in flight plus two queued records
	if len(f.server.cleanupQueue) != 2 {
		t.Fatalf("queued cleanup lost: %d", len(f.server.cleanupQueue))
	}
	leases.resume()
	second := nextCleanupBatch(t, leases)
	if len(second.records) != 2 {
		t.Fatalf("backlog did not combine: %d", len(second.records))
	}
	for i, want := range []writerlease.Record{wantB, wantC} {
		got := second.records[i]
		got.Expires, want.Expires = got.Expires.UTC(), want.Expires.UTC()
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("cleanup changed exact renewed token: got %+v want %+v", got, want)
		}
	}
	waitCleanupTasks(t, f.server)
	if len(f.server.cleanupSlots) != 0 || len(f.server.cleanupQueue) != 0 || leases.scalars.Load() != 0 {
		t.Fatalf("cleanup leaked permits/work or used scalar: permits=%d queue=%d scalar=%d", len(f.server.cleanupSlots), len(f.server.cleanupQueue), leases.scalars.Load())
	}
	select {
	case <-f.server.cleanupWorkerDone:
		t.Fatal("task drain stopped the running worker")
	default:
	}
	begin, err := other.(*File).call(context.Background(), "direct.begin", request{Size: 1})
	if err != nil || begin.Direct == nil {
		t.Fatalf("completed cleanup did not restore admission: %v", err)
	}
	abortCleanupPlan(t, other.(*File), *begin.Direct)
	nextCleanupBatch(t, leases)
	waitCleanupTasks(t, f.server)
}

func TestLeaseCleanupBatchRealRPCMaximumAndNoLostTasks(t *testing.T) {
	leases := newCleanupBatchLeases(true)
	f := cleanupFixture(t, writerlease.MaxReleaseBatch+2, leases)
	first, plan := beginCleanupPlan(t, f, "first")
	abortCleanupPlan(t, first, plan)
	if call := nextCleanupBatch(t, leases); len(call.records) != 1 {
		t.Fatalf("first batch: %d", len(call.records))
	}
	want := map[string]bool{plan.ID: true}
	for i := 0; i < writerlease.MaxReleaseBatch+1; i++ {
		file, plan := beginCleanupPlan(t, f, fmt.Sprintf("backlog-%d", i))
		want[plan.ID] = true
		abortCleanupPlan(t, file, plan)
	}
	leases.resume()
	for _, size := range []int{writerlease.MaxReleaseBatch, 1} {
		call := nextCleanupBatch(t, leases)
		if len(call.records) != size {
			t.Fatalf("batch count=%d want=%d", len(call.records), size)
		}
		for _, record := range call.records {
			if !want[record.ID] {
				t.Fatal("unknown/duplicate cleanup")
			}
			delete(want, record.ID)
		}
	}
	delete(want, plan.ID)
	waitCleanupTasks(t, f.server)
	if len(want) != 0 || len(f.server.cleanupSlots) != 0 {
		t.Fatalf("cleanup lost work: records=%d permits=%d", len(want), len(f.server.cleanupSlots))
	}
}

func TestLeaseCleanupBatchRealRPCFailuresReturnBudget(t *testing.T) {
	for _, outcome := range []string{"acquire-error", "acquire-canceled", "plan-error", "cleanup-error", "cleanup-canceled"} {
		t.Run(outcome, func(t *testing.T) {
			leases := newCleanupBatchLeases(false)
			f := cleanupFixture(t, 1, leases)
			file, err := f.client.CreateData(context.Background(), 1, "failure", 0600)
			if err != nil {
				t.Fatal(err)
			}
			q := request{Size: 1}
			leases.controlMu.Lock()
			switch outcome {
			case "acquire-error":
				leases.acquireErr = writerlease.ErrConflict
			case "acquire-canceled":
				leases.acquireErr = context.Canceled
			case "plan-error":
				q.GrantFormat = 999
			case "cleanup-error":
				leases.batchErr = errors.New("injected cleanup failure")
			case "cleanup-canceled":
				leases.batchErr = context.Canceled
			}
			leases.controlMu.Unlock()
			begin, err := file.(*File).call(context.Background(), "direct.begin", q)
			if outcome == "cleanup-error" || outcome == "cleanup-canceled" {
				if err != nil || begin.Direct == nil {
					t.Fatalf("begin: %v", err)
				}
				abortCleanupPlan(t, file.(*File), *begin.Direct)
			} else if err == nil {
				t.Fatal("injected begin failure accepted")
			}
			waitCleanupTasks(t, f.server)
			if len(f.server.cleanupSlots) != 0 || leases.scalars.Load() != 0 {
				t.Fatalf("failure retained budget or scalar fallback: permits=%d scalar=%d", len(f.server.cleanupSlots), leases.scalars.Load())
			}
			leases.controlMu.Lock()
			leases.acquireErr, leases.batchErr = nil, nil
			leases.controlMu.Unlock()
			next, plan := beginCleanupPlan(t, f, "after-failure")
			abortCleanupPlan(t, next, plan)
			waitCleanupTasks(t, f.server)
		})
	}
}

func TestLeaseCleanupBatchRealRPCCloseDrainsFinalLiveLease(t *testing.T) {
	leases := newCleanupBatchLeases(true)
	f := cleanupFixture(t, 1, leases)
	file, _ := beginCleanupPlan(t, f, "close-live")
	f.server.mu.Lock()
	shared := f.server.files[file.Inode()]
	tracked := &closeReleaseTrackedFile{DataFile: shared.file, externalFile: shared.file.(externalFile)}
	shared.file = tracked
	f.server.mu.Unlock()
	closeCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.server.Close(closeCtx) }()
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 1 {
		t.Fatal("Close did not queue its final live lease")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close deadline: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close ignored its deadline")
	}
	if tracked.calls.Load() != 0 || len(f.server.cleanupSlots) != 1 {
		t.Fatal("Close lost in-flight cleanup or closed storage")
	}
	select {
	case <-f.server.cleanupWorkerDone:
		t.Fatal("server cancellation discarded cleanup")
	default:
	}
	leases.resume()
	select {
	case <-f.server.cleanupWorkerDone:
	case <-time.After(time.Second):
		t.Fatal("sealed cleanup worker did not join")
	}
	if tracked.calls.Load() != 0 || len(f.server.cleanupSlots) != 0 {
		t.Fatal("cleanup waiter closed storage or leaked budget")
	}
	if err := f.server.Close(context.Background()); err != nil || tracked.calls.Load() != 1 {
		t.Fatalf("Close retry: count=%d error=%v", tracked.calls.Load(), err)
	}
	if err := f.server.Close(context.Background()); err != nil || tracked.calls.Load() != 1 {
		t.Fatalf("repeated Close: count=%d error=%v", tracked.calls.Load(), err)
	}
}

func TestLeaseCleanupWorkerUsesEarliestDeadlineAndSkipsExpired(t *testing.T) {
	leases := newCleanupBatchLeases(false)
	s := &Server{cleanupBatch: leases, cleanupSlots: make(chan struct{}, 3), cleanupQueue: make(chan leaseCleanup, 3), cleanupWorkerDone: make(chan struct{})}
	deadlines := []time.Time{time.Now().Add(-time.Second), time.Now().Add(time.Second), time.Now().Add(2 * time.Second)}
	for i, deadline := range deadlines {
		s.cleanupSlots <- struct{}{}
		s.releaseWG.Add(1)
		s.cleanupQueue <- leaseCleanup{record: writerlease.Record{ID: fmt.Sprint(i)}, deadline: deadline}
	}
	close(s.cleanupQueue)
	go s.runLeaseCleanup()
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 2 || call.records[0].ID != "1" || !call.deadline.Equal(deadlines[1]) {
		t.Fatalf("expired task/earliest deadline changed: %+v", call)
	}
	select {
	case <-s.cleanupWorkerDone:
	case <-time.After(time.Second):
		t.Fatal("worker did not finish")
	}
	waitCleanupTasks(t, s)
	if len(s.cleanupSlots) != 0 {
		t.Fatal("expired task retained budget")
	}
}

func TestLeaseCleanupWorkerDeadlineCancellationReturnsEveryPermit(t *testing.T) {
	leases := newCleanupBatchLeases(true)
	defer leases.resume()
	s := &Server{cleanupBatch: leases, cleanupSlots: make(chan struct{}, 2), cleanupQueue: make(chan leaseCleanup, 2), cleanupWorkerDone: make(chan struct{})}
	deadline := time.Now().Add(100 * time.Millisecond)
	for i := 0; i < 2; i++ {
		s.cleanupSlots <- struct{}{}
		s.releaseWG.Add(1)
		s.cleanupQueue <- leaseCleanup{record: writerlease.Record{ID: fmt.Sprint(i)}, deadline: deadline}
	}
	close(s.cleanupQueue)
	go s.runLeaseCleanup()
	call := nextCleanupBatch(t, leases)
	if len(call.records) != 2 || !call.deadline.Equal(deadline) {
		t.Fatalf("batch deadline: %+v", call)
	}
	select {
	case <-s.cleanupWorkerDone:
	case <-time.After(time.Second):
		t.Fatal("deadline did not cancel the blocked batch")
	}
	waitCleanupTasks(t, s)
	if len(s.cleanupSlots) != 0 {
		t.Fatal("canceled batch retained cleanup permits")
	}
}
