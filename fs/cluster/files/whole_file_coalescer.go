package files

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/core"
)

// wholeFileCoalesceKey is the only grouping identity the coalescer may merge.
// A connection generation is always part of the key. With the multi-parent
// create capability a generation may span directories; otherwise the parent
// remains part of the key because the older batch method takes one parent.
type wholeFileCoalesceKey struct {
	parent     uint64
	generation uint64
}

type wholeFileCoalesceResult struct {
	result WholeFileCloseResult
	err    error
}

type wholeFileCoalesceCall struct {
	parent     uint64
	generation uint64
	name       string
	body       []byte
	ctx        context.Context
	reply      chan wholeFileCoalesceResult

	// mu arbitrates who owns the result when the caller's context expires
	// while the batch is already in flight. A per-request mutex is used only
	// for this handoff; it is never consistency state.
	mu        sync.Mutex
	delivered bool
	abandoned bool
}

// wholeFileKeyGate serializes groups that target the same parent and
// connection generation. Same-key groups must stay ordered: dispatching two
// of them concurrently makes the first batch's writers return early, so the
// next window sees a thinner arrival stream and forms smaller batches. Gates
// are reference counted so an idle parent leaves no map entry behind.
type wholeFileKeyGate struct {
	ch   chan struct{}
	refs int
}

// wholeFileCoalescer is an opt-in bounded immediate-batching lane for scalar
// CreateDataWriteClose calls. It only ever drives the already proven K-file
// create/prepare/publish batch protocol; it does not merge sessions, leases,
// receipts, mappings, Authority commands or durability boundaries. A single
// call is executed on the scalar lane, and a batch that is definitely refused
// before any mutation (for example one duplicate name) is re-run one call at a
// time so an unrelated name still succeeds.
//
// The coalescer is deliberately client-side and per-Client: the scalar flow
// crosses the upload boundary between create/prepare and the final publish, so
// a server cannot join two independent in-flight scalar requests without
// holding one response. The server batch methods remain the sole execution
// path once a group is formed.
type wholeFileCoalescer struct {
	client      *Client
	window      time.Duration
	maxItems    int
	multiParent bool
	ctx         context.Context
	cancel      context.CancelFunc
	queue       chan *wholeFileCoalesceCall
	done        chan struct{}
	once        sync.Once
	wg          sync.WaitGroup

	// dispatchSem bounds how many independent groups prepare/upload/publish
	// at once. The server already admits each item independently; running
	// groups concurrently keeps a multi-parent burst from collapsing into a
	// serial sequence of singleton scalar calls. The bound is the same K used
	// by one group, so the coalescer never multiplies the configured batch
	// width by an unbounded worker pool.
	dispatchSem chan struct{}
	dispatchWG  sync.WaitGroup
	keyMu       sync.Mutex
	keyGates    map[wholeFileCoalesceKey]*wholeFileKeyGate

	// cleanupMu gates cleanup goroutine registration against stop. Once stop
	// has closed the gate, an abandoned handle is closed inline with the
	// already-cancelled coalescer context, so the session close that follows
	// owns any handle that could not be released here.
	cleanupMu sync.Mutex
	stopped   bool

	// fastPaths counts lone calls that bypassed the collection timer. The
	// counter is diagnostic only; it never affects delivery or batching.
	fastPaths atomic.Uint64
	// loneStreak is owned by run. It becomes nonzero only after consecutive
	// windows produced no multi-call group, so a fresh or concurrently-loaded
	// client always gets the full collection window first.
	loneStreak atomic.Int32
	// pairStreak records consecutive two-call groups. A stable two-writer
	// client is faster on its independent scalar lane than on pair batches, so
	// after two pair windows the second concurrent caller may bypass collection.
	// Any wider group resets the evidence. inFlight covers coalesced and scalar
	// callers, letting reservation require an exact two-caller population rather
	// than guessing from queue depth.
	pairStreak   atomic.Int32
	inFlight     atomic.Int64
	pairBypasses atomic.Uint64
}

// EnableWholeFileCoalescing opts this Client into bounded aggregation of
// concurrent scalar whole-file writes into the existing K-file batch request.
// window bounds how long the first waiting call may delay a group; maxItems is
// capped by the server's K=8 batch limit. It requires the whole-file batch
// capability now and returns ENOTSUP without changing the client otherwise.
// Call it before sharing the Client between writers. Disable with
// DisableWholeFileCoalescing or Close.
func (c *Client) EnableWholeFileCoalescing(window time.Duration, maxItems int) error {
	if c == nil {
		return syscall.EINVAL
	}
	if window <= 0 || window > 25*time.Millisecond {
		return syscall.EINVAL
	}
	if maxItems < 2 || maxItems > maxWholeFileWriteBatch {
		return syscall.EINVAL
	}
	c.connectionMu.RLock()
	supported := c.hasWholeFileCloseBatchLocked(c.info)
	multiParent := c.hasWholeFileCloseMultiParentBatchLocked(c.info)
	c.connectionMu.RUnlock()
	if !supported {
		return syscall.ENOTSUP
	}
	ctx, cancel := context.WithCancel(c.ctx)
	co := &wholeFileCoalescer{
		client: c, window: window, maxItems: maxItems, multiParent: multiParent, ctx: ctx, cancel: cancel,
		queue: make(chan *wholeFileCoalesceCall, maxItems*4), done: make(chan struct{}),
		dispatchSem: make(chan struct{}, maxItems), keyGates: make(map[wholeFileCoalesceKey]*wholeFileKeyGate),
	}
	if old := c.coalescer.Swap(co); old != nil {
		old.stop()
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		co.run()
	}()
	return nil
}

// DisableWholeFileCoalescing stops aggregation. Calls already queued or in
// flight receive their own outcome; new calls use the scalar lane.
func (c *Client) DisableWholeFileCoalescing() {
	if c == nil {
		return
	}
	if co := c.coalescer.Swap(nil); co != nil {
		co.stop()
	}
}

// reserveCall counts this whole-file call until its coalesced or scalar path
// returns. A stable pair population deliberately uses the scalar lane: two
// independent callers already overlap there, while a pair batch adds a fixed
// latency that is only amortized at wider groups.
func (co *wholeFileCoalescer) reserveCall() (func(), bool) {
	inFlight := co.inFlight.Add(1)
	release := func() { co.inFlight.Add(-1) }
	if inFlight > 2 {
		co.pairStreak.Store(0)
		return release, false
	}
	if inFlight == 2 && co.pairStreak.Load() >= 2 {
		co.pairBypasses.Add(1)
		return release, true
	}
	return release, false
}

func (co *wholeFileCoalescer) request(ctx context.Context, parent uint64, name string, body []byte) (WholeFileCloseResult, error, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, err, true
	}
	if err := co.ctx.Err(); err != nil {
		return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, err, true
	}
	co.client.connectionMu.RLock()
	generation := co.client.generation
	co.client.connectionMu.RUnlock()
	call := &wholeFileCoalesceCall{
		parent: parent, generation: generation, name: name, body: body, ctx: ctx,
		reply: make(chan wholeFileCoalesceResult, 1),
	}
	select {
	case co.queue <- call:
	default:
		// The bounded queue is saturated. Running the caller's own scalar
		// flow is slower but always correct and keeps admission bounded.
		return WholeFileCloseResult{}, nil, false
	}
	select {
	case reply := <-call.reply:
		return reply.result, reply.err, true
	case <-ctx.Done():
		co.abandon(call)
		return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, ctx.Err(), true
	}
}

// abandon transfers ownership of any completed-but-unclaimed handle. Whichever
// side observes the other first performs the single cleanup exactly once.
func (co *wholeFileCoalescer) abandon(call *wholeFileCoalesceCall) {
	call.mu.Lock()
	if call.delivered {
		call.mu.Unlock()
		reply := <-call.reply
		co.cleanup(reply.result)
		return
	}
	call.abandoned = true
	call.mu.Unlock()
}

func (co *wholeFileCoalescer) deliver(call *wholeFileCoalesceCall, reply wholeFileCoalesceResult) {
	call.mu.Lock()
	if call.abandoned {
		call.mu.Unlock()
		co.cleanup(reply.result)
		return
	}
	call.delivered = true
	call.reply <- reply
	call.mu.Unlock()
}

// cleanup releases a handle whose caller stopped waiting after creation. It is
// ordinary file.close; the durable create and any prepared object keep their
// existing server-side ownership until that close or the session ends.
func (co *wholeFileCoalescer) cleanup(result WholeFileCloseResult) {
	if result.File == nil || result.Closed {
		return
	}
	closeFile := func() {
		ctx, cancel := context.WithTimeout(co.ctx, 10*time.Second)
		defer cancel()
		_ = result.File.Close(ctx)
	}
	co.cleanupMu.Lock()
	if co.stopped {
		co.cleanupMu.Unlock()
		closeFile()
		return
	}
	co.wg.Add(1)
	co.cleanupMu.Unlock()
	go func() {
		defer co.wg.Done()
		closeFile()
	}()

}

func (co *wholeFileCoalescer) run() {
	defer func() {
		co.dispatchWG.Wait()
		close(co.done)
	}()
	for {
		var first *wholeFileCoalesceCall
		select {
		case <-co.ctx.Done():
			co.failQueued(co.ctx.Err())
			return
		case first = <-co.queue:
		}
		if co.loneStreak.Load() >= 2 && co.noQueuedPeer() {
			co.fastPaths.Add(1)
			co.dispatch([]*wholeFileCoalesceCall{first})
			continue
		}
		groups := make(map[wholeFileCoalesceKey][]*wholeFileCoalesceCall)
		sawBatch := false
		add := func(call *wholeFileCoalesceCall) {
			key := co.key(call)
			group := append(groups[key], call)
			if len(group) >= co.maxItems {
				sawBatch = true
				delete(groups, key)
				co.submit(group)
				return
			}
			groups[key] = group
		}
		add(first)
		deadline := time.NewTimer(co.window)
		flushing := false
		for !flushing {
			select {
			case call := <-co.queue:
				add(call)
			case <-deadline.C:
				flushing = true
			case <-co.ctx.Done():
				deadline.Stop()
				for _, group := range groups {
					co.failGroup(group, co.ctx.Err())
				}
				co.failQueued(co.ctx.Err())
				return
			}
		}
		deadline.Stop()
		lone := !sawBatch
		for _, group := range groups {
			if len(group) > 1 {
				lone = false
				break
			}
		}
		if lone {
			co.loneStreak.Add(1)
		} else {
			co.loneStreak.Store(0)
		}
		for _, group := range groups {
			co.submit(group)
		}
		// Let this window's groups finish before collecting the next one.
		// Same-key writers then queue behind a real batch instead of drifting
		// into many tiny windows, which is what keeps K near maxItems under
		// sustained load. Distinct keys still run concurrently inside the
		// window; the wait is the batching boundary, not a global lock.
		co.dispatchWG.Wait()
	}
}

// noQueuedPeer lets a truly lone caller skip the collection timer. A 25 µs
// timer wake can be delayed by scheduler contention, so a sequential client
// otherwise pays milliseconds per call for a batch that can never form. Two
// yields give concurrently-started callers a chance to enter the queue; if a
// peer appears the normal bounded window still decides the batch. The queue
// length is only an admission hint: delivery, cancellation and unknown-result
// semantics stay in the per-call handoff.
func (co *wholeFileCoalescer) noQueuedPeer() bool {
	for range 2 {
		if len(co.queue) != 0 {
			return false
		}
		runtime.Gosched()
	}
	return len(co.queue) == 0
}

func (co *wholeFileCoalescer) key(call *wholeFileCoalesceCall) wholeFileCoalesceKey {
	if co.multiParent {
		return wholeFileCoalesceKey{generation: call.generation}
	}
	return wholeFileCoalesceKey{parent: call.parent, generation: call.generation}
}

// submit starts one already-formed group and returns while it runs. Groups
// for distinct keys may prepare/upload/publish concurrently; groups for the
// same key wait on a small gate so their writers cannot return early and
// fragment the next collection window into smaller batches. The semaphore
// bounds the number of keys actually driving RPCs at once; a waiting group
// holds no slot. Shutdown cancels both waits and drains every submitted group.
func (co *wholeFileCoalescer) submit(group []*wholeFileCoalesceCall) {
	if len(group) == 0 {
		return
	}
	key := co.key(group[0])
	gate := co.acquireKeyGate(key)
	co.dispatchWG.Add(1)
	go func() {
		defer co.dispatchWG.Done()
		defer co.releaseKeyGate(key, gate)
		select {
		case gate.ch <- struct{}{}:
			defer func() { <-gate.ch }()
		case <-co.ctx.Done():
			co.failGroup(group, co.ctx.Err())
			return
		}
		select {
		case co.dispatchSem <- struct{}{}:
			defer func() { <-co.dispatchSem }()
		case <-co.ctx.Done():
			co.failGroup(group, co.ctx.Err())
			return
		}
		co.dispatch(group)
	}()
}

func (co *wholeFileCoalescer) acquireKeyGate(key wholeFileCoalesceKey) *wholeFileKeyGate {
	co.keyMu.Lock()
	defer co.keyMu.Unlock()
	gate := co.keyGates[key]
	if gate == nil {
		gate = &wholeFileKeyGate{ch: make(chan struct{}, 1)}
		co.keyGates[key] = gate
	}
	gate.refs++
	return gate
}

func (co *wholeFileCoalescer) releaseKeyGate(key wholeFileCoalesceKey, gate *wholeFileKeyGate) {
	co.keyMu.Lock()
	defer co.keyMu.Unlock()
	gate.refs--
	if gate.refs == 0 {
		delete(co.keyGates, key)
	}
}

func (co *wholeFileCoalescer) failQueued(err error) {
	if err == nil {
		err = syscall.ESHUTDOWN
	}
	for {
		select {
		case call := <-co.queue:
			co.deliver(call, wholeFileCoalesceResult{result: WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, err: err})
		default:
			return
		}
	}
}

func (co *wholeFileCoalescer) failGroup(group []*wholeFileCoalesceCall, err error) {
	if err == nil {
		err = syscall.ESHUTDOWN
	}
	for _, call := range group {
		co.deliver(call, wholeFileCoalesceResult{result: WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, err: err})
	}
}

func (co *wholeFileCoalescer) dispatch(group []*wholeFileCoalesceCall) {
	live := group[:0]
	for _, call := range group {
		if call.ctx != nil && call.ctx.Err() != nil {
			// Dropped before any server mutation; no handle exists.
			co.deliver(call, wholeFileCoalesceResult{result: WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, err: call.ctx.Err()})
			continue
		}
		live = append(live, call)
	}
	if len(live) == 0 {
		return
	}
	if len(live) == 1 {
		info := co.client.volumeInfoSnapshot()
		result, err := co.client.createDataWriteCloseDirect(co.ctx, live[0].parent, live[0].name, live[0].body, info)
		co.deliver(live[0], wholeFileCoalesceResult{result: result, err: err})
		return
	}
	if len(live) != 2 {
		co.pairStreak.Store(0)
	}
	items := make([]WholeFileWriteItem, len(live))
	for index, call := range live {
		items[index] = WholeFileWriteItem{Parent: call.parent, Name: call.name, Body: call.body}
	}
	var results []WholeFileCloseResult
	var err error
	if co.multiParent {
		results, err = co.client.CreateDataWriteCloseBatchMultiParent(co.ctx, items)
	} else {
		results, err = co.client.CreateDataWriteCloseBatch(co.ctx, live[0].parent, items)
	}
	if wholeFileBatchDefinitelyRefused(results, err) {
		if len(live) == 2 {
			co.pairStreak.Store(0)
		}
		// No create ran. Re-run each call on the scalar lane so one duplicate
		// name cannot fail an unrelated name and cannot fake a success.
		for _, call := range live {
			info := co.client.volumeInfoSnapshot()
			result, scalarErr := co.client.createDataWriteCloseDirect(co.ctx, call.parent, call.name, call.body, info)
			co.deliver(call, wholeFileCoalesceResult{result: result, err: scalarErr})
		}
		return
	}
	if len(live) == 2 {
		if err == nil {
			co.pairStreak.Add(1)
		} else {
			co.pairStreak.Store(0)
		}
	}
	for index, call := range live {
		itemErr := err
		if results[index].Closed {
			itemErr = nil
		}
		co.deliver(call, wholeFileCoalesceResult{result: results[index], err: itemErr})
	}
}

// wholeFileBatchDefinitelyRefused proves the batch returned a definite refusal
// before any item acquired ownership. Only that class is safe to re-run on the
// scalar lane; an indeterminate or transport outcome is never replayed.
func wholeFileBatchDefinitelyRefused(results []WholeFileCloseResult, err error) bool {
	if err == nil || errors.Is(err, clustermeta.ErrIndeterminate) {
		return false
	}
	if core.Errno(err) == 0 {
		return false
	}
	for _, result := range results {
		if result.File != nil || result.Closed || result.Outcome != WholeFileCloseUnknown {
			return false
		}
	}
	return true
}

func (co *wholeFileCoalescer) stop() {
	co.once.Do(co.cancel)
	<-co.done
	co.cleanupMu.Lock()
	co.stopped = true
	co.cleanupMu.Unlock()
	co.wg.Wait()
}

// volumeInfoSnapshot returns an immutable capability snapshot for this exact
// connection. The scalar helper must not read c.info through a later reconnect.
func (c *Client) volumeInfoSnapshot() VolumeInfo {
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.info
}
