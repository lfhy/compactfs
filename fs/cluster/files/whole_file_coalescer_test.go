package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// enableWholeFileCoalescer is the only supported test/opt-in surface. The
// window is short so a test never depends on wall-clock scheduling beyond the
// bounded wait itself.
func enableWholeFileCoalescer(t *testing.T, client *Client, maxItems int) {
	t.Helper()
	if err := client.EnableWholeFileCoalescing(25*time.Millisecond, maxItems); err != nil {
		t.Fatalf("enable whole-file coalescing: %v", err)
	}
	t.Cleanup(client.DisableWholeFileCoalescing)
}

func TestWholeFileCoalescerGroupsConcurrentScalarCalls(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, nil)
	if !client.HasWholeFileCloseBatch() {
		t.Fatal("whole-file batch capability not negotiated")
	}
	enableWholeFileCoalescer(t, client, 4)
	calls.reset()
	puts := f.dataPuts.Load()

	const writers = 4
	names := make([]string, writers)
	bodies := make([][]byte, writers)
	for index := 0; index < writers; index++ {
		names[index] = fmt.Sprintf("coalesced-%d", index)
		bodies[index] = bytes.Repeat([]byte{byte('a' + index)}, 4096)
	}
	results := make([]WholeFileCloseResult, writers)
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for index := 0; index < writers; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			results[index], errs[index] = client.CreateDataWriteClose(f.ctx, 1, names[index], bodies[index])
		}(index)
	}
	wg.Wait()
	for index := range results {
		if errs[index] != nil {
			t.Fatalf("item %d: %v", index, errs[index])
		}
		if !results[index].Closed || results[index].Outcome != WholeFileCloseDurableClosed ||
			results[index].Path != WholeFileClosePathCombined || results[index].File == nil {
			t.Fatalf("item %d not durably closed: %+v", index, results[index])
		}
	}
	inodes := make(map[uint64]struct{}, writers)
	for index := range results {
		if _, duplicate := inodes[results[index].File.Inode()]; duplicate {
			t.Fatalf("duplicate inode %d across coalesced items", results[index].File.Inode())
		}
		inodes[results[index].File.Inode()] = struct{}{}
		entry, err := f.namespace.LookupAttr(1, names[index])
		if err != nil || entry.Inode != results[index].File.Inode() || entry.Size != int64(len(bodies[index])) {
			t.Fatalf("entry %q=%+v err=%v", names[index], entry, err)
		}
		publishCommitReadback(t, f.files, results[index].File.Inode(), bodies[index])
	}
	want := map[string]int{
		"create_data_with_lease_multi_parent_batch":   1,
		"direct.begin_prepare_batch":                  1,
		publishCloseBatchMethod:                       1,
		"direct.create_data_with_lease_begin_prepare": 0,
		"direct.publish_commit_close":                 0,
		"create_data_with_lease":                      0,
	}
	got := make(map[string]int)
	calls.mu.Lock()
	for method, count := range calls.methods {
		if _, watched := want[method]; watched {
			got[method] = count
		}
	}
	calls.mu.Unlock()
	for method, count := range want {
		if got[method] != count {
			t.Fatalf("method %s calls=%d want=%d (all=%v)", method, got[method], count, calls.methods)
		}
	}
	if delta := f.dataPuts.Load() - puts; delta != 3*writers {
		t.Fatalf("Data PUTs=%d want=%d", delta, 3*writers)
	}
	if groups := f.groupSnapshot(); len(groups) != 2 {
		t.Fatalf("coalesced ranges=%+v want 2", groups)
	}
}

// Two independent parents must be able to prepare and publish at the same
// time. Before the concurrent dispatcher, run() blocked inside the first
// group's publish RPC, so a multi-directory burst became a serial sequence of
// batch round trips even though the server admits every item independently.
func TestWholeFileCoalescerDispatchesDistinctParentsConcurrently(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	parents := make([]uint64, 2)
	for index := range parents {
		entry, err := f.namespace.Create(f.ctx, 1, fmt.Sprintf("coalesced-dir-%d", index), meta.KindDirectory, 0o755, 0, 0)
		if err != nil {
			t.Fatalf("create parent %d: %v", index, err)
		}
		parents[index] = entry.Inode
	}
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	concurrent := make(chan struct{})
	var once sync.Once
	go func() {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			once.Do(func() { close(release) })
			return
		}
		select {
		case <-entered:
			close(concurrent)
		case <-time.After(2 * time.Second):
		}
		once.Do(func() { close(release) })
	}()
	client, _ := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == publishCloseBatchMethod {
			entered <- struct{}{}
			<-release
		}
		return next()
	})
	// Preserve the pre-multi-parent lane so two parents form two independently
	// dispatched groups. The multi-parent merge has its own test below.
	client.connectionMu.Lock()
	client.info.CreateWithLeaseMultiParentBatch = false
	client.connectionMu.Unlock()
	enableWholeFileCoalescer(t, client, 2)

	const writers = 4
	var wg sync.WaitGroup
	errs := make([]error, writers)
	for index := 0; index < writers; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			result, err := client.CreateDataWriteClose(f.ctx, parents[index%len(parents)], fmt.Sprintf("coalesced-concurrent-%d", index), []byte("concurrent dispatch"))
			if err == nil && (!result.Closed || result.Outcome != WholeFileCloseDurableClosed) {
				err = fmt.Errorf("item %d not durably closed: %+v", index, result)
			}
			errs[index] = err
		}(index)
	}
	wg.Wait()
	for index, err := range errs {
		if err != nil {
			t.Fatalf("writer %d: %v", index, err)
		}
	}
	select {
	case <-concurrent:
	case <-time.After(time.Second):
		t.Fatal("independent coalescer groups never overlapped in publish")
	}
}

func TestWholeFileCoalescerLoneCallUsesScalarLane(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, nil)
	enableWholeFileCoalescer(t, client, 8)
	calls.reset()
	co := client.coalescer.Load()
	fastPaths := co.fastPaths.Load()
	co.loneStreak.Store(2)
	body := []byte("lone coalescer call")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "coalesced-lone", body)
	if err != nil {
		t.Fatal(err)
	}
	if got := co.fastPaths.Load(); got != fastPaths+1 {
		t.Fatalf("lone call collection-window bypasses=%d want=%d", got, fastPaths+1)
	}
	if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
		t.Fatalf("lone result=%+v", result)
	}
	if got := calls.count("direct.create_data_with_lease_begin_prepare"); got != 1 {
		t.Fatalf("scalar fused create/prepare calls=%d want=1", got)
	}
	if got := calls.count("direct.publish_commit_close"); got != 1 {
		t.Fatalf("scalar final calls=%d want=1", got)
	}
	if got := calls.count("create_data_with_lease_batch"); got != 0 {
		t.Fatalf("batch create calls=%d want=0 for a lone call", got)
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
}

func TestWholeFileCoalescerSequentialCallsEnterFastPath(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	enableWholeFileCoalescer(t, client, 8)
	co := client.coalescer.Load()
	for index := range 3 {
		body := []byte(fmt.Sprintf("sequential-fast-%d", index))
		result, err := client.CreateDataWriteClose(f.ctx, 1, fmt.Sprintf("coalesced-sequential-%d", index), body)
		if err != nil || !result.Closed || result.Outcome != WholeFileCloseDurableClosed {
			t.Fatalf("call %d result=%+v err=%v", index, result, err)
		}
		publishCommitReadback(t, f.files, result.File.Inode(), body)
	}
	if got := co.fastPaths.Load(); got < 1 {
		t.Fatalf("three sequential calls entered the collection-window bypass %d times", got)
	}
}

func TestWholeFileCoalescerIsolatesDuplicateName(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, nil)
	enableWholeFileCoalescer(t, client, 4)
	calls.reset()
	body := []byte("same name payload")
	results := make([]WholeFileCloseResult, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for index := 0; index < 2; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			results[index], errs[index] = client.CreateDataWriteClose(f.ctx, 1, "coalesced-duplicate", body)
		}(index)
	}
	wg.Wait()
	successes, failures := 0, 0
	for index := range results {
		switch {
		case errs[index] == nil && results[index].Closed:
			successes++
		case errs[index] != nil && !results[index].Closed && core.Errno(errs[index]) == syscall.EEXIST:
			failures++
		default:
			t.Fatalf("item %d unexpected result=%+v err=%v", index, results[index], errs[index])
		}
	}
	if successes != 1 || failures != 1 {
		t.Fatalf("duplicate coalescing successes=%d failures=%d want 1/1", successes, failures)
	}
	entry, err := f.namespace.LookupAttr(1, "coalesced-duplicate")
	if err != nil || entry.Inode == 0 {
		t.Fatalf("duplicate success not visible: %+v err=%v", entry, err)
	}
	publishCommitReadback(t, f.files, entry.Inode, body)
	if got := calls.count("create_data_with_lease_batch"); got != 0 {
		t.Fatalf("batch create attempts=%d want=0 (duplicate rejected before the wire)", got)
	}
	if got := calls.count("direct.create_data_with_lease_begin_prepare"); got != 2 {
		t.Fatalf("scalar fallback create attempts=%d want=2 (one duplicate refusal)", got)
	}
	if got := calls.count("direct.publish_commit_close"); got != 1 {
		t.Fatalf("scalar fallback final calls=%d want=1", got)
	}
}

func TestWholeFileCoalescerCancelledWhileQueued(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, nil)
	enableWholeFileCoalescer(t, client, 4)
	calls.reset()
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	resultCh := make(chan WholeFileCloseResult, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := client.CreateDataWriteClose(ctx, 1, "coalesced-cancelled", []byte("cancelled"))
		resultCh <- result
		errCh <- err
	}()
	time.Sleep(2 * time.Millisecond)
	cancel()
	result := <-resultCh
	err := <-errCh
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel while queued err=%v want context.Canceled", err)
	}
	if result.Closed {
		t.Fatal("cancelled queued call reported closed")
	}
	if got := calls.count("direct.create_data_with_lease_begin_prepare"); got != 0 {
		t.Fatalf("cancelled queued call reached the server: %d", got)
	}
	if _, err := f.namespace.LookupAttr(1, "coalesced-cancelled"); err == nil {
		t.Fatal("cancelled queued call created a name")
	}
}

func TestWholeFileCoalescerUnknownFinalACKIsNotReplayed(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == publishCloseBatchMethod {
			return nil, errors.New("injected final batch link loss")
		}
		return next()
	})
	enableWholeFileCoalescer(t, client, 4)
	calls.reset()
	results := make([]WholeFileCloseResult, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for index := 0; index < 2; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			body := []byte(fmt.Sprintf("unknown-ack-%d", index))
			results[index], errs[index] = client.CreateDataWriteClose(f.ctx, 1, fmt.Sprintf("coalesced-unknown-%d", index), body)
		}(index)
	}
	wg.Wait()
	for index := range results {
		if errs[index] == nil || results[index].Closed || results[index].Outcome == WholeFileCloseDurableClosed {
			t.Fatalf("item %d fabricated success result=%+v err=%v", index, results[index], errs[index])
		}
	}
	if got := calls.count(publishCloseBatchMethod); got != 1 {
		t.Fatalf("final batch attempts=%d want exactly 1 (no replay)", got)
	}
	if got := calls.count("direct.publish_commit_close"); got != 0 {
		t.Fatalf("unknown batch fell back to scalar final calls=%d", got)
	}
}

func TestWholeFileCoalescerPartialPrepareFailsClosed(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, calls := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
		if method == "direct.begin_prepare_batch" {
			return directBeginPrepareBatchReply{Items: []directBeginPrepareBatchItemReply{{Status: beginPrepareFallback}}}, nil
		}
		return next()
	})
	enableWholeFileCoalescer(t, client, 4)
	calls.reset()
	results := make([]WholeFileCloseResult, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for index := 0; index < 2; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			results[index], errs[index] = client.CreateDataWriteClose(f.ctx, 1, fmt.Sprintf("coalesced-partial-%d", index), []byte("partial"))
		}(index)
	}
	wg.Wait()
	for index := range results {
		if errs[index] == nil || results[index].Closed {
			t.Fatalf("item %d not failed closed: result=%+v err=%v", index, results[index], errs[index])
		}
	}
	if got := calls.count(publishCloseBatchMethod); got != 0 {
		t.Fatalf("partial prepare reached final publication %d times", got)
	}
	if got := calls.count("direct.publish_commit_close"); got != 0 {
		t.Fatalf("partial prepare fell back to scalar final calls=%d", got)
	}
}

func TestWholeFileCoalescerRequiresBatchCapability(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	client, _ := newWholeFileClient(t, f.files, true, nil)
	if client.HasWholeFileCloseBatch() {
		t.Fatal("old peer unexpectedly advertises the whole-file batch")
	}
	if err := client.EnableWholeFileCoalescing(25*time.Millisecond, 8); err == nil {
		t.Fatal("coalescer enabled without the whole-file batch capability")
	}
	if client.coalescer.Load() != nil {
		t.Fatal("failed enable retained a coalescer")
	}
}
