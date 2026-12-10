package files

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func TestScalarPublishCloseCoalescerCancellationBeforeClaimIsDefinite(t *testing.T) {
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	co := testScalarPublishCloseCoalescer(serverCtx, 100*time.Millisecond)
	defer func() {
		stopServer()
		select {
		case <-co.done:
		case <-time.After(5 * time.Second):
			t.Fatal("coalescer did not stop")
		}
	}()
	var publishes atomic.Int64
	co.publish = func(context.Context, []publishCloseBatchInput) (any, error) {
		publishes.Add(1)
		return publishCloseBatchReply{}, nil
	}
	co.publishScalar = func(context.Context, publishCloseBatchInput) (any, error) {
		publishes.Add(1)
		return reply{}, nil
	}
	go co.run()

	callerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan scalarPublishCloseResult, 1)
	go func() {
		value, err, handled := co.request(callerCtx, cluster.Principal{ID: "writer"}, request{
			Session: "session", Handle: "handle", Lease: "lease", ObjectID: "object",
		})
		if !handled {
			t.Error("queued request unexpectedly fell back")
		}
		done <- scalarPublishCloseResult{value: value, err: err}
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case got := <-done:
		result, ok := got.value.(reply)
		if !ok || result.WholeFileStatus != wholeFileRejected || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("pre-dispatch cancellation=%+v err=%v", got.value, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pre-dispatch cancellation did not return")
	}
	time.Sleep(2 * co.window)
	if publishes.Load() != 0 {
		t.Fatalf("pre-dispatch cancellation entered publication %d times", publishes.Load())
	}
}

func TestScalarPublishCloseCoalescerCancellationAfterClaimIsUnknownAndNeverReplays(t *testing.T) {
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	co := testScalarPublishCloseCoalescer(serverCtx, time.Millisecond)
	var scalarCalls, batchCalls atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	co.publishScalar = func(context.Context, publishCloseBatchInput) (any, error) {
		scalarCalls.Add(1)
		once.Do(func() { close(started) })
		<-release
		return reply{WholeFileStatus: wholeFileDurableClosed}, nil
	}
	co.publish = func(context.Context, []publishCloseBatchInput) (any, error) {
		batchCalls.Add(1)
		return publishCloseBatchReply{}, nil
	}
	go co.run()
	defer func() {
		stopServer()
		select {
		case <-co.done:
		case <-time.After(5 * time.Second):
			t.Fatal("coalescer did not stop")
		}
	}()

	callerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan scalarPublishCloseResult, 1)
	go func() {
		value, err, _ := co.request(callerCtx, cluster.Principal{ID: "writer"}, request{
			Session: "session", Handle: "handle", Lease: "lease", ObjectID: "object",
		})
		done <- scalarPublishCloseResult{value: value, err: err}
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("publication did not start")
	}
	cancel()
	select {
	case got := <-done:
		result, ok := got.value.(reply)
		if !ok || result.WholeFileStatus != wholeFileOutcomeUnknown || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("post-claim cancellation=%+v err=%v", got.value, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("post-claim cancellation did not return")
	}
	close(release)
	if scalarCalls.Load() != 1 || batchCalls.Load() != 0 {
		t.Fatalf("post-claim cancellation replayed: scalar=%d batch=%d", scalarCalls.Load(), batchCalls.Load())
	}
}

func TestScalarPublishCloseCoalescerMalformedReplyIsUnknownWithoutScalarReplay(t *testing.T) {
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	co := testScalarPublishCloseCoalescer(serverCtx, 5*time.Millisecond)
	var batchCalls, scalarCalls atomic.Int64
	co.publish = func(_ context.Context, inputs []publishCloseBatchInput) (any, error) {
		batchCalls.Add(1)
		if len(inputs) != 2 {
			t.Errorf("malformed-reply group size=%d want 2", len(inputs))
		}
		return "malformed", nil
	}
	co.publishScalar = func(context.Context, publishCloseBatchInput) (any, error) {
		scalarCalls.Add(1)
		return reply{WholeFileStatus: wholeFileDurableClosed}, nil
	}
	go co.run()
	defer func() {
		stopServer()
		select {
		case <-co.done:
		case <-time.After(5 * time.Second):
			t.Fatal("coalescer did not stop")
		}
	}()

	start := make(chan struct{})
	results := make(chan scalarPublishCloseResult, 2)
	for index := 0; index < 2; index++ {
		go func(index int) {
			<-start
			value, err, _ := co.request(context.Background(), cluster.Principal{ID: "writer"}, request{
				Session: "session", Handle: "handle-" + string(rune('a'+index)), Lease: "lease-" + string(rune('a'+index)), ObjectID: "object",
			})
			results <- scalarPublishCloseResult{value: value, err: err}
		}(index)
	}
	close(start)
	for index := 0; index < 2; index++ {
		select {
		case got := <-results:
			result, ok := got.value.(reply)
			if !ok || result.WholeFileStatus != wholeFileOutcomeUnknown || !errors.Is(got.err, errScalarPublishCloseReply) {
				t.Fatalf("malformed reply result=%+v err=%v", got.value, got.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("malformed coalesced reply did not return")
		}
	}
	if batchCalls.Load() != 1 || scalarCalls.Load() != 0 {
		t.Fatalf("malformed reply replayed scalar=%d batch=%d", scalarCalls.Load(), batchCalls.Load())
	}
}

func TestScalarPublishCloseCoalescerDefiniteAllRejectedFallsBackOncePerCall(t *testing.T) {
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	co := testScalarPublishCloseCoalescer(serverCtx, 5*time.Millisecond)
	var batchCalls atomic.Int64
	co.publish = func(_ context.Context, inputs []publishCloseBatchInput) (any, error) {
		batchCalls.Add(1)
		answer := publishCloseBatchReply{Items: make([]publishCloseBatchItemResult, len(inputs))}
		for index := range answer.Items {
			answer.Items[index] = publishCloseBatchItemResult{Status: wholeFileRejected, Errno: uint32(syscall.ESTALE)}
		}
		return answer, nil
	}
	co.publishScalar = func(_ context.Context, input publishCloseBatchInput) (any, error) {
		if input.Item.Handle == "handle-a" {
			return reply{WholeFileStatus: wholeFileDurableClosed}, nil
		}
		return wholeFileFailure(wholeFileRejected, nil, syscall.EACCES), nil
	}
	go co.run()
	defer func() {
		stopServer()
		select {
		case <-co.done:
		case <-time.After(5 * time.Second):
			t.Fatal("coalescer did not stop")
		}
	}()

	start := make(chan struct{})
	results := make(chan struct {
		handle string
		value  any
		err    error
	}, 2)
	for _, handle := range []string{"handle-a", "handle-b"} {
		go func(handle string) {
			<-start
			value, err, _ := co.request(context.Background(), cluster.Principal{ID: "writer"}, request{
				Session: "session", Handle: handle, Lease: "lease-" + handle, ObjectID: "object",
			})
			results <- struct {
				handle string
				value  any
				err    error
			}{handle, value, err}
		}(handle)
	}
	close(start)
	outcomes := map[string]reply{}
	for index := 0; index < 2; index++ {
		select {
		case got := <-results:
			outcomes[got.handle] = got.value.(reply)
		case <-time.After(5 * time.Second):
			t.Fatal("all-rejected fallback did not return")
		}
	}
	if outcomes["handle-a"].WholeFileStatus != wholeFileDurableClosed ||
		outcomes["handle-b"].WholeFileStatus != wholeFileRejected || outcomes["handle-b"].Errno != uint32(syscall.EACCES) {
		t.Fatalf("independent fallback outcomes=%+v", outcomes)
	}
	if batchCalls.Load() != 1 || co.scalarFallback.Load() != 1 {
		t.Fatalf("fallback batch=%d groups=%d", batchCalls.Load(), co.scalarFallback.Load())
	}
}

func TestScalarPublishCloseCoalescerShutdownDrainsWithoutPublication(t *testing.T) {
	serverCtx, stopServer := context.WithCancel(context.Background())
	co := testScalarPublishCloseCoalescer(serverCtx, 100*time.Millisecond)
	var publishes atomic.Int64
	co.publish = func(context.Context, []publishCloseBatchInput) (any, error) {
		publishes.Add(1)
		return publishCloseBatchReply{}, nil
	}
	co.publishScalar = func(context.Context, publishCloseBatchInput) (any, error) {
		publishes.Add(1)
		return reply{}, nil
	}
	go co.run()
	done := make(chan scalarPublishCloseResult, 1)
	go func() {
		value, err, _ := co.request(context.Background(), cluster.Principal{ID: "writer"}, request{
			Session: "session", Handle: "handle", Lease: "lease", ObjectID: "object",
		})
		done <- scalarPublishCloseResult{value: value, err: err}
	}()
	time.Sleep(10 * time.Millisecond)
	stopServer()
	select {
	case got := <-done:
		result, ok := got.value.(reply)
		if !ok || result.WholeFileStatus != wholeFileRejected || !errors.Is(got.err, syscall.ESHUTDOWN) {
			t.Fatalf("shutdown drain=%+v err=%v", got.value, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not drain the queued request")
	}
	select {
	case <-co.done:
	case <-time.After(5 * time.Second):
		t.Fatal("coalescer worker did not exit")
	}
	if publishes.Load() != 0 {
		t.Fatalf("queued shutdown entered publication %d times", publishes.Load())
	}
}

func TestScalarPublishCloseCoalescerIsolatedCallersStopPayingWindow(t *testing.T) {
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	co := testScalarPublishCloseCoalescer(serverCtx, 200*time.Millisecond)
	var publishes atomic.Int64
	co.publishScalar = func(context.Context, publishCloseBatchInput) (any, error) {
		publishes.Add(1)
		return reply{WholeFileStatus: wholeFileDurableClosed}, nil
	}
	go co.run()
	defer func() {
		stopServer()
		select {
		case <-co.done:
		case <-time.After(5 * time.Second):
			t.Fatal("coalescer did not stop")
		}
	}()

	call := func(handle string) scalarPublishCloseResult {
		value, err, handled := co.request(context.Background(), cluster.Principal{ID: "writer"}, request{
			Session: "session", Handle: handle, Lease: "lease-" + handle, ObjectID: "object",
		})
		if !handled {
			t.Fatalf("queued request %s unexpectedly fell back", handle)
		}
		return scalarPublishCloseResult{value: value, err: err}
	}

	start := time.Now()
	first := call("first")
	firstReply, firstOK := first.value.(reply)
	if first.err != nil || !firstOK || firstReply.WholeFileStatus != wholeFileDurableClosed {
		t.Fatalf("first isolated request=%+v err=%v", first.value, first.err)
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
		t.Fatalf("initial isolated request did not exercise the collection window: %s", elapsed)
	}

	start = time.Now()
	second := call("second")
	secondReply, secondOK := second.value.(reply)
	if second.err != nil || !secondOK || secondReply.WholeFileStatus != wholeFileDurableClosed {
		t.Fatalf("second isolated request=%+v err=%v", second.value, second.err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("quiet coalescer kept charging the window: %s", elapsed)
	}
	if publishes.Load() != 2 {
		t.Fatalf("isolated publications=%d want 2", publishes.Load())
	}
}

func TestScalarPublishCloseCoalescerAutoDoesNotDelayIsolatedCaller(t *testing.T) {
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	co := testScalarPublishCloseCoalescer(serverCtx, 200*time.Millisecond)
	co.peerWait.Store(false)
	var publishes atomic.Int64
	co.publishScalar = func(context.Context, publishCloseBatchInput) (any, error) {
		publishes.Add(1)
		return reply{WholeFileStatus: wholeFileDurableClosed}, nil
	}
	go co.run()
	defer func() {
		stopServer()
		select {
		case <-co.done:
		case <-time.After(5 * time.Second):
			t.Fatal("coalescer did not stop")
		}
	}()

	start := time.Now()
	value, err, handled := co.request(context.Background(), cluster.Principal{ID: "writer"}, request{
		Session: "session", Handle: "first", Lease: "lease-first", ObjectID: "object",
	})
	if !handled || err != nil {
		t.Fatalf("auto isolated request handled=%t err=%v", handled, err)
	}
	ack, ok := value.(reply)
	if !ok || ack.WholeFileStatus != wholeFileDurableClosed {
		t.Fatalf("auto isolated request=%+v", value)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("auto mode delayed an isolated caller: %s", elapsed)
	}
	if publishes.Load() != 1 {
		t.Fatalf("isolated publications=%d want 1", publishes.Load())
	}
	if co.pending.Load() != 0 {
		t.Fatalf("auto isolated pending=%d want 0", co.pending.Load())
	}
}

func TestScalarPublishCloseCoalescerAutoBatchesAfterPeer(t *testing.T) {
	serverCtx, stopServer := context.WithCancel(context.Background())
	defer stopServer()
	co := testScalarPublishCloseCoalescer(serverCtx, 200*time.Millisecond)
	co.peerWait.Store(false)
	scalarStarted := make(chan struct{})
	releaseScalar := make(chan struct{})
	var scalarOnce sync.Once
	co.publishScalar = func(context.Context, publishCloseBatchInput) (any, error) {
		scalarOnce.Do(func() { close(scalarStarted) })
		<-releaseScalar
		return reply{WholeFileStatus: wholeFileDurableClosed}, nil
	}
	batchSizes := make(chan int, 4)
	co.publish = func(_ context.Context, inputs []publishCloseBatchInput) (any, error) {
		batchSizes <- len(inputs)
		answer := publishCloseBatchReply{Items: make([]publishCloseBatchItemResult, len(inputs))}
		for index := range answer.Items {
			answer.Items[index].Status = wholeFileDurableClosed
		}
		return answer, nil
	}
	go co.run()
	defer func() {
		stopServer()
		select {
		case <-co.done:
		case <-time.After(5 * time.Second):
			t.Fatal("coalescer did not stop")
		}
	}()

	results := make(chan scalarPublishCloseResult, 4)
	call := func(handle string) {
		value, err, handled := co.request(context.Background(), cluster.Principal{ID: "writer"}, request{
			Session: "session", Handle: handle, Lease: "lease-" + handle, ObjectID: "object",
		})
		if !handled {
			err = errors.Join(err, errors.New("auto request unexpectedly fell back"))
		}
		results <- scalarPublishCloseResult{value: value, err: err}
	}
	go call("first")
	select {
	case <-scalarStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first auto call did not enter the scalar lane")
	}
	for _, handle := range []string{"second", "third", "fourth"} {
		go call(handle)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(co.queue) < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(co.queue) < 3 {
		t.Fatalf("queued peers=%d want 3", len(co.queue))
	}
	close(releaseScalar)
	for index := 0; index < 4; index++ {
		select {
		case result := <-results:
			if result.err != nil {
				t.Fatalf("auto final %d err=%v", index, result.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("auto final did not return")
		}
	}
	if co.batches.Load() == 0 || co.maxGroup.Load() < 2 {
		t.Fatalf("auto mode did not batch after observing peers: batches=%d max=%d", co.batches.Load(), co.maxGroup.Load())
	}
	if co.pending.Load() != 0 {
		t.Fatalf("auto pending=%d after all results", co.pending.Load())
	}
	select {
	case size := <-batchSizes:
		if size < 2 {
			t.Fatalf("auto mode published a non-batch group of %d", size)
		}
	case <-time.After(time.Second):
		t.Fatal("auto mode did not invoke the batch lane")
	}
}

func TestPublishCloseCoalesceAutoCreatesAdaptiveCoalescer(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.PublishCloseCoalesceAuto = true
	})
	if f.files.server.publishClose == nil {
		t.Fatal("publish-close auto mode did not create the coalescer")
	}
	if f.files.server.publishClose.window != scalarPublishCloseAutoWindow {
		t.Fatalf("publish-close auto window=%s want=%s", f.files.server.publishClose.window, scalarPublishCloseAutoWindow)
	}
	if f.files.server.publishClose.peerWait.Load() {
		t.Fatal("publish-close auto mode started with a mandatory peer wait")
	}
}

func testScalarPublishCloseCoalescer(ctx context.Context, window time.Duration) *scalarPublishCloseCoalescer {
	co := &scalarPublishCloseCoalescer{
		ctx:       ctx,
		window:    window,
		queue:     make(chan *scalarPublishCloseCall, 16),
		done:      make(chan struct{}),
		accepting: true,
	}
	co.peerWait.Store(true)
	return co
}

type coalescerFinalBarrier struct {
	arrivals chan struct{}
	release  chan struct{}
	sessions chan string
}

func newCoalescerFinalBarrier() *coalescerFinalBarrier {
	return &coalescerFinalBarrier{
		arrivals: make(chan struct{}, maxCreateBatchItems),
		release:  make(chan struct{}),
		sessions: make(chan string, maxCreateBatchItems),
	}
}

func (b *coalescerFinalBarrier) hook(_ context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
	if method == "direct.publish_commit_close" {
		var q request
		if err := json.Unmarshal(raw, &q); err != nil {
			return nil, err
		}
		b.sessions <- q.Session
		b.arrivals <- struct{}{}
		select {
		case <-b.release:
		case <-time.After(10 * time.Second):
			return nil, errors.New("final barrier timed out")
		}
	}
	return next()
}

func (b *coalescerFinalBarrier) wait(t *testing.T, want int) []string {
	t.Helper()
	sessions := make([]string, 0, want)
	for len(sessions) < want {
		select {
		case <-b.arrivals:
			sessions = append(sessions, <-b.sessions)
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d/%d final requests reached the server", len(sessions), want)
		}
	}
	return sessions
}

type coalescerFinalResult struct {
	handle string
	ack    reply
	err    error
}

func TestScalarPublishCloseCoalescerMergesIndependentSessions(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.PublishCloseCoalesceWindow = 5 * time.Millisecond
	})
	if f.files.server.publishClose == nil {
		t.Fatal("publish-close coalescer was not created")
	}
	barrier := newCoalescerFinalBarrier()
	clientA, _ := newWholeFileClient(t, f.files, false, barrier.hook)
	clientB, _ := newWholeFileClient(t, f.files, false, barrier.hook)
	bodyA := []byte("independent session A")
	bodyB := []byte("independent session B")
	fileA, preparedA := wholeFilePrepare(t, clientA, "coalesced-session-a", bodyA)
	fileB, preparedB := wholeFilePrepare(t, clientB, "coalesced-session-b", bodyB)

	start := make(chan struct{})
	results := make(chan coalescerFinalResult, 2)
	call := func(handle string, file *File, prepared preparedWholeFile) {
		<-start
		ack, err := file.call(t.Context(), "direct.publish_commit_close", request{
			Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts,
		})
		results <- coalescerFinalResult{handle: handle, ack: ack, err: err}
	}
	go call("a", fileA, preparedA)
	go call("b", fileB, preparedB)
	close(start)
	sessions := barrier.wait(t, 2)
	close(barrier.release)
	if sessions[0] == sessions[1] {
		t.Fatalf("independent clients shared a server session %q", sessions[0])
	}
	outcomes := map[string]coalescerFinalResult{}
	for index := 0; index < 2; index++ {
		select {
		case result := <-results:
			outcomes[result.handle] = result
		case <-time.After(10 * time.Second):
			t.Fatal("coalesced cross-session final did not return")
		}
	}
	for _, handle := range []string{"a", "b"} {
		result := outcomes[handle]
		if result.err != nil || result.ack.WholeFileStatus != wholeFileDurableClosed {
			t.Fatalf("cross-session %s final=%+v err=%v", handle, result.ack, result.err)
		}
	}
	if f.files.server.publishClose.batches.Load() == 0 || f.files.server.publishClose.maxGroup.Load() < 2 {
		t.Fatalf("cross-session final did not coalesce: batches=%d max=%d",
			f.files.server.publishClose.batches.Load(), f.files.server.publishClose.maxGroup.Load())
	}
	publishCommitReadback(t, f.files, fileA.Inode(), bodyA)
	publishCommitReadback(t, f.files, fileB.Inode(), bodyB)
}

func TestScalarPublishCloseCoalescerStaleItemDoesNotMaskValidItem(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.PublishCloseCoalesceWindow = 5 * time.Millisecond
	})
	barrier := newCoalescerFinalBarrier()
	clientA, _ := newWholeFileClient(t, f.files, false, barrier.hook)
	clientB, _ := newWholeFileClient(t, f.files, false, barrier.hook)
	bodyA := []byte("valid held by coalescer")
	bodyB := []byte("stale refused by coalescer")
	fileA, preparedA := wholeFilePrepare(t, clientA, "coalesced-valid-A", bodyA)
	fileB, preparedB := wholeFilePrepare(t, clientB, "coalesced-stale-B", bodyB)
	staleReceipts := append([]clusterdata.Receipt(nil), preparedB.receipts...)
	staleReceipts[0].Signature = "bad"

	start := make(chan struct{})
	results := make(chan coalescerFinalResult, 2)
	call := func(handle string, file *File, prepared preparedWholeFile, receipts []clusterdata.Receipt) {
		<-start
		ack, err := file.call(t.Context(), "direct.publish_commit_close", request{
			Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: receipts,
		})
		results <- coalescerFinalResult{handle: handle, ack: ack, err: err}
	}
	go call("valid", fileA, preparedA, preparedA.receipts)
	go call("stale", fileB, preparedB, staleReceipts)
	close(start)
	barrier.wait(t, 2)
	close(barrier.release)

	outcomes := map[string]coalescerFinalResult{}
	for index := 0; index < 2; index++ {
		select {
		case result := <-results:
			outcomes[result.handle] = result
		case <-time.After(10 * time.Second):
			t.Fatal("mixed coalesced final did not return")
		}
	}
	if valid := outcomes["valid"]; valid.err != nil || valid.ack.WholeFileStatus != wholeFileDurableClosed {
		t.Fatalf("valid item=%+v err=%v", valid.ack, valid.err)
	}
	if stale := outcomes["stale"]; !errors.Is(stale.err, syscall.EACCES) || stale.ack.WholeFileStatus != wholeFileRejected {
		t.Fatalf("stale item=%+v err=%v", stale.ack, stale.err)
	}
	if f.files.server.publishClose.scalarFallback.Load() == 0 {
		t.Fatal("definite all-rejected group did not exercise independent scalar retry")
	}
	publishCommitReadback(t, f.files, fileA.Inode(), bodyA)
	if _, err := f.files.server.cfg.Store.ResolveChunkReference(t.Context(), chunk.Hash(bodyB), int64(len(bodyB))); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("stale item publication unexpectedly resolved: %v", err)
	}
	if err := fileB.Close(t.Context()); err != nil {
		t.Fatalf("close stale create handle: %v", err)
	}
}

// A shared batch can fail during placement planning even after every receipt
// verifies. That is a definite no-proposal outcome, so the valid member's
// reservation must survive for the independent scalar retry; only the broken
// member may fail. Without that ownership boundary, one bad volume epoch turns
// an unrelated file's final into EIO.
func TestScalarPublishCloseCoalescerPlanRejectionKeepsValidReservation(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, func(cfg *ServerConfig) {
		cfg.PublishCloseCoalesceWindow = 5 * time.Millisecond
	})
	barrier := newCoalescerFinalBarrier()
	clientA, _ := newWholeFileClient(t, f.files, false, barrier.hook)
	clientB, _ := newWholeFileClient(t, f.files, false, barrier.hook)
	bodyA := []byte("valid reservation must survive plan rejection")
	bodyB := []byte("planned volume epoch is stale")
	fileA, preparedA := wholeFilePrepare(t, clientA, "coalesced-plan-valid", bodyA)
	fileB, preparedB := wholeFilePrepare(t, clientB, "coalesced-plan-stale", bodyB)

	f.files.server.mu.Lock()
	leaseB := f.files.server.leases[preparedB.plan.ID]
	var objectB *preparedObject
	if leaseB != nil {
		objectB = leaseB.objects[preparedB.object.ID]
	}
	if objectB == nil {
		f.files.server.mu.Unlock()
		t.Fatal("server-side prepared object B missing")
	}
	objectB.prepared.VolumeEpoch++
	f.files.server.mu.Unlock()

	start := make(chan struct{})
	results := make(chan coalescerFinalResult, 2)
	call := func(handle string, file *File, prepared preparedWholeFile) {
		<-start
		ack, err := file.call(t.Context(), "direct.publish_commit_close", request{
			Lease: prepared.plan.ID, ObjectID: prepared.object.ID, Receipts: prepared.receipts,
		})
		results <- coalescerFinalResult{handle: handle, ack: ack, err: err}
	}
	go call("valid", fileA, preparedA)
	go call("stale", fileB, preparedB)
	close(start)
	barrier.wait(t, 2)
	close(barrier.release)

	outcomes := map[string]coalescerFinalResult{}
	for index := 0; index < 2; index++ {
		select {
		case result := <-results:
			outcomes[result.handle] = result
		case <-time.After(10 * time.Second):
			t.Fatal("plan-rejected coalesced final did not return")
		}
	}
	if valid := outcomes["valid"]; valid.err != nil || valid.ack.WholeFileStatus != wholeFileDurableClosed {
		t.Fatalf("valid item after plan rejection=%+v err=%v", valid.ack, valid.err)
	}
	if stale := outcomes["stale"]; !errors.Is(stale.err, syscall.EIO) || stale.ack.WholeFileStatus != wholeFileRejected {
		t.Fatalf("stale-plan item=%+v err=%v", stale.ack, stale.err)
	}
	if co := f.files.server.publishClose; co == nil || co.batches.Load() == 0 || co.maxGroup.Load() < 2 {
		t.Fatalf("plan rejection did not exercise a coalesced group: %+v", co)
	}
	if f.files.server.publishClose.scalarFallback.Load() == 0 {
		t.Fatal("plan rejection did not exercise the independent scalar retry")
	}
	publishCommitReadback(t, f.files, fileA.Inode(), bodyA)
	if _, err := f.files.server.cfg.Store.ResolveChunkReference(t.Context(), chunk.Hash(bodyB), int64(len(bodyB))); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("stale-plan item publication unexpectedly resolved: %v", err)
	}
	if err := fileB.Close(t.Context()); err != nil {
		t.Fatalf("close stale-plan create handle: %v", err)
	}
}
