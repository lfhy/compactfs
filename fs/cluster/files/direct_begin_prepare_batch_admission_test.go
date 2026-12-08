package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func directBatchAdmissionState(s *Server) (slots, leases, pending int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingBatchSlots, len(s.leases), s.pendingBegins
}

// TestDirectBeginPrepareBatchSlotReservationIsBoundedAndReturned exercises the
// admission primitive directly: a reservation that cannot be satisfied waits
// only until the request context ends, returns a definite EAGAIN, and never
// changes the budget. Releasing the holder makes the same request admissible.
func TestDirectBeginPrepareBatchSlotReservationIsBoundedAndReturned(t *testing.T) {
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) { cfg.MaxPlans = 4 })
	s := f.server
	ctx := t.Context()
	if err := s.reserveDirectBeginPrepareBatchSlots(ctx, 4); err != nil {
		t.Fatalf("reserve full budget: %v", err)
	}
	if slots, leases, pending := directBatchAdmissionState(s); slots != 4 || leases != 0 || pending != 0 {
		t.Fatalf("reserved state slots/leases/pending=%d/%d/%d want=4/0/0", slots, leases, pending)
	}
	deadline, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := s.reserveDirectBeginPrepareBatchSlots(deadline, 1); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("over-budget reservation error=%v want EAGAIN", err)
	}
	if waited := time.Since(started); waited < 100*time.Millisecond {
		t.Fatalf("over-budget reservation returned after %v, before its context", waited)
	}
	if slots, _, _ := directBatchAdmissionState(s); slots != 4 {
		t.Fatalf("failed reservation changed budget: slots=%d want=4", slots)
	}
	s.releaseDirectBeginPrepareBatchSlots(4)
	if slots, _, _ := directBatchAdmissionState(s); slots != 0 {
		t.Fatalf("released budget slots=%d want=0", slots)
	}
	if err := s.reserveDirectBeginPrepareBatchSlots(ctx, 4); err != nil {
		t.Fatalf("reserve after release: %v", err)
	}
	s.releaseDirectBeginPrepareBatchSlots(4)
	if slots, _, _ := directBatchAdmissionState(s); slots != 0 {
		t.Fatalf("final budget slots=%d want=0", slots)
	}
}

// TestDirectBeginPrepareBatchNinthBatchTimesOutDefinitely fills the production
// MaxPlans budget with an explicit reservation (the state eight admitted K=8
// batches occupy) and then runs a real begin/prepare batch against it. The
// ninth batch must wait for its own context, report every item as a rejected
// EAGAIN, and leave no plan, lease or reservation behind.
func TestDirectBeginPrepareBatchNinthBatchTimesOutDefinitely(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) { cfg.MaxPlans = 64 })
	client, _ := newWholeFileClient(t, f.files, false, nil)
	const count = maxDirectBeginPrepareBatch
	bodies := make([][]byte, count)
	createItems := make([]CreateBatchItem, count)
	for index := range bodies {
		bodies[index] = bytes.Repeat([]byte{byte('a' + index)}, 1024)
		copy(bodies[index], fmt.Sprintf("ninth-%02d", index))
		createItems[index] = CreateBatchItem{Name: fmt.Sprintf("ninth-%02d.bin", index), Size: int64(len(bodies[index]))}
	}
	created, err := client.CreateDataWithLeaseBatch(f.ctx, 1, createItems)
	if err != nil {
		t.Fatalf("create batch before admission probe: %v", err)
	}
	files := make([]*File, count)
	beginItems := make([]directBeginPrepareBatchItem, count)
	for index, file := range created {
		typed, ok := file.(*File)
		if !ok || typed == nil {
			t.Fatalf("create batch item %d has unexpected handle %T", index, file)
		}
		files[index] = typed
		beginItems[index], err = typed.beginPrepareRequest(bodies[index])
		if err != nil {
			t.Fatalf("build begin/prepare item %d: %v", index, err)
		}
	}
	s := f.files.server
	s.mu.Lock()
	session, ok := s.sessions[client.session]
	s.mu.Unlock()
	if !ok {
		t.Fatal("client session is not registered on the files server")
	}
	principal := cluster.Principal{ID: session.principal}
	for accessKey, identity := range f.files.server.cfg.Keys {
		if identity.Principal == session.principal {
			principal = cluster.Principal{ID: identity.Principal, AccessKeyID: accessKey, Roles: identity.Roles, NamespaceID: identity.NamespaceID}
			break
		}
	}
	if principal.AccessKeyID == "" {
		t.Fatalf("no configured identity for session principal %q", session.principal)
	}
	if err := s.reserveDirectBeginPrepareBatchSlots(f.ctx, 64); err != nil {
		t.Fatalf("occupy production plan budget: %v", err)
	}
	short, cancel := context.WithTimeout(f.ctx, 250*time.Millisecond)
	defer cancel()
	started := time.Now()
	result, err := s.handleDirectBeginPrepareBatch(short, principal, request{Session: client.session, BatchBeginPrepare: beginItems})
	if err != nil {
		t.Fatalf("ninth batch returned an RPC error instead of a definite refusal: %v", err)
	}
	reply, ok := result.(directBeginPrepareBatchReply)
	if !ok {
		t.Fatalf("ninth batch reply type=%T", result)
	}
	if len(reply.Items) != count {
		t.Fatalf("ninth batch items=%d want=%d", len(reply.Items), count)
	}
	for index, item := range reply.Items {
		if item.Status != "rejected" || item.Errno != uint32(syscall.EAGAIN) || item.Direct != nil || item.Object != nil {
			t.Fatalf("ninth batch item %d=%+v want rejected EAGAIN without a plan", index, item)
		}
	}
	if waited := time.Since(started); waited < 200*time.Millisecond {
		t.Fatalf("ninth batch refused after %v, before its context expired", waited)
	}
	if slots, leases, pending := directBatchAdmissionState(s); slots != 64 || leases != 0 || pending != 0 {
		t.Fatalf("refused ninth batch left slots/leases/pending=%d/%d/%d want=64/0/0", slots, leases, pending)
	}
	s.releaseDirectBeginPrepareBatchSlots(64)
	if slots, _, _ := directBatchAdmissionState(s); slots != 0 {
		t.Fatalf("released production budget slots=%d want=0", slots)
	}
	// The same exact request must prepare once capacity exists again; this is
	// the recovery half of the bounded wait, not a replay of an unknown result.
	result, err = s.handleDirectBeginPrepareBatch(f.ctx, principal, request{Session: client.session, BatchBeginPrepare: beginItems})
	if err != nil {
		t.Fatalf("batch after capacity return: %v", err)
	}
	reply, ok = result.(directBeginPrepareBatchReply)
	if !ok || len(reply.Items) != count {
		t.Fatalf("batch after capacity return reply=%T/%+v", result, result)
	}
	for index, item := range reply.Items {
		if item.Status != beginPreparePrepared || item.Direct == nil || item.Direct.ID == "" {
			for abortIndex, earlier := range reply.Items {
				if earlier.Direct != nil && earlier.Direct.ID != "" {
					files[abortIndex].abortDirect(earlier.Direct.ID)
				}
			}
			t.Fatalf("batch after capacity return item %d=%+v", index, item)
		}
	}
	for index, item := range reply.Items {
		files[index].abortDirect(item.Direct.ID)
	}
	for _, file := range files {
		if err := file.Close(f.ctx); err != nil {
			t.Fatalf("close aborted admission probe file: %v", err)
		}
	}
	if slots, leases, pending := directBatchAdmissionState(s); slots != 0 || leases != 0 || pending != 0 {
		t.Fatalf("final admission state slots/leases/pending=%d/%d/%d want=0/0/0", slots, leases, pending)
	}
}

// TestDirectBeginPrepareBatchProductionBudgetAdmitsConcurrentWriters runs the
// production bound (MaxPlans=64) with eight concurrent K=8 whole-file batches:
// exactly 64 live plans. Every file must reach durable_closed through the
// combined lane, so a scalar fallback cannot be counted as batch admission.
func TestDirectBeginPrepareBatchProductionBudgetAdmitsConcurrentWriters(t *testing.T) {
	// Keep the measured variable at the production Files plan budget. The
	// fixture's Data operation slots and writer-lease bound are raised so 64
	// genuinely concurrent RF3 uploads and create leases are not rejected by
	// test-shortcut limits before the Files admission path is exercised.
	previousData, previousLeases := cdcConsensusDataConcurrency, cdcConsensusLeaseCapacity
	cdcConsensusDataConcurrency, cdcConsensusLeaseCapacity = 128, 256
	t.Cleanup(func() { cdcConsensusDataConcurrency, cdcConsensusLeaseCapacity = previousData, previousLeases })
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) { cfg.MaxPlans = 64 })
	if got := f.files.server.cfg.MaxPlans; got != 64 {
		t.Fatalf("fixture MaxPlans=%d want production default 64", got)
	}
	client, calls := newWholeFileClient(t, f.files, false, nil)
	const writers, perWriter = 8, maxWholeFileWriteBatch
	ctx, cancel := context.WithTimeout(f.ctx, 25*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for writer := 0; writer < writers; writer++ {
		wg.Add(1)
		go func(writer int) {
			defer wg.Done()
			items := make([]WholeFileWriteItem, perWriter)
			for index := range items {
				body := bytes.Repeat([]byte{byte('a' + writer)}, 4096)
				copy(body, fmt.Sprintf("w%02d-i%02d", writer, index))
				items[index] = WholeFileWriteItem{Name: fmt.Sprintf("w%02d-i%02d.bin", writer, index), Body: body}
			}
			results, err := client.CreateDataWriteCloseBatch(ctx, 1, items)
			if err != nil {
				errs <- fmt.Errorf("writer %d: %w", writer, err)
				return
			}
			for index, result := range results {
				if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
					errs <- fmt.Errorf("writer %d item %d=%+v", writer, index, result)
					return
				}
			}
		}(writer)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if calls.count("direct.begin_prepare_batch") != writers {
		t.Fatalf("begin/prepare batch calls=%d want=%d", calls.count("direct.begin_prepare_batch"), writers)
	}
	if calls.count("direct.begin_prepare") != 0 {
		t.Fatalf("scalar begin/prepare fallback calls=%d want=0", calls.count("direct.begin_prepare"))
	}
	if calls.count(publishCloseBatchMethod) != writers {
		t.Fatalf("publish batch calls=%d want=%d", calls.count(publishCloseBatchMethod), writers)
	}
	if slots, leases, pending := directBatchAdmissionState(f.files.server); slots != 0 || leases != 0 || pending != 0 {
		t.Fatalf("admission state leaked slots/leases/pending=%d/%d/%d", slots, leases, pending)
	}
}

// TestDirectBeginPrepareBatchReusesCreateCleanupPermits pins the other half of
// full-budget admission: K create-with-lease reservations already hold K
// cleanup permits, exactly the MaxPlans channel capacity. Each first write must
// adopt its own reservation's permit instead of asking for a second one, or a
// K=MaxPlans batch could never begin. The old order needed MaxPlans+1 permits
// and failed deterministically with busy.
func TestDirectBeginPrepareBatchReusesCreateCleanupPermits(t *testing.T) {
	const budget = 8
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) { cfg.MaxPlans = budget })
	client, calls := newWholeFileClient(t, f.files, false, nil)
	items := make([]WholeFileWriteItem, budget)
	for index := range items {
		body := bytes.Repeat([]byte{byte('a' + index)}, 4096)
		copy(body, fmt.Sprintf("permit-%02d", index))
		items[index] = WholeFileWriteItem{Name: fmt.Sprintf("permit-%02d.bin", index), Body: body}
	}
	results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, items)
	if err != nil {
		t.Fatalf("full-budget batch: %v", err)
	}
	for index, result := range results {
		if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
			t.Fatalf("full-budget item %d=%+v", index, result)
		}
	}
	if calls.count("direct.begin_prepare_batch") != 1 || calls.count("direct.begin_prepare") != 0 {
		t.Fatalf("full-budget batch calls=%v", calls.methods)
	}
	s := f.files.server
	// The final release is asynchronous by design; wait for the bounded cleanup
	// worker to return all eight adopted permits before asserting no drift.
	awaitBeginState(t, s, func() bool {
		return len(s.cleanupSlots) == 0 && s.pendingBatchSlots == 0 && len(s.leases) == 0 && s.pendingBegins == 0
	})
}
