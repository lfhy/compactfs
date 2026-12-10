package files

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

const (
	scalarPublishCloseQueue      = maxCreateBatchItems * 4
	scalarPublishCloseAutoWindow = 5 * time.Millisecond
)

// scalarPublishCloseCoalescer schedules concurrent scalar whole-file final
// requests into the existing bounded K-file publication range. It is not a
// distributed consistency mechanism: every input keeps its exact principal,
// session, handle, lease, object, receipts and fence/CAS validation. A group
// shares only the local lock window and the already-supported ordered publish
// range.
//
// Queue admission is the sole ownership transfer. Before admission a caller may
// be refused locally; after admission the coalescer owns processing even if the
// caller cancels. That cancellation is reported as an unknown outcome because
// the queued request may already have committed. No admitted request is ever
// replayed through a second lane.
type scalarPublishCloseCoalescer struct {
	server *Server
	ctx    context.Context
	window time.Duration
	queue  chan *scalarPublishCloseCall
	done   chan struct{}

	// admissionMu is a local scheduling gate, not consistency state. It closes
	// the race between enqueueing a request and the worker draining the queue
	// during shutdown. accepting is protected by admissionMu.
	admissionMu sync.Mutex
	accepting   bool
	// peerWait suppresses the collection delay for an isolated caller. The
	// worker starts with it enabled so an initial burst can still assemble,
	// disable it after one lone group, and re-enable it as soon as a request
	// observes another caller already queued. It is local scheduling state and
	// never participates in request ownership or consistency decisions.
	peerWait atomic.Bool
	// pending counts admitted callers that have not received their one final
	// result. Auto mode uses an overlap of two admitted callers as the only signal
	// to enable its internal scheduling window; queue length alone is ambiguous
	// because a single call occupies a slot while the worker is dispatching.
	pending atomic.Int64

	publish       func(context.Context, []publishCloseBatchInput) (any, error)
	publishScalar func(context.Context, publishCloseBatchInput) (any, error)
	arrival       func()
	admitted      func()
	workerStart   func()

	batches        atomic.Uint64
	maxGroup       atomic.Int64
	scalarFallback atomic.Uint64
}

type scalarPublishCloseCall struct {
	ctx   context.Context
	input publishCloseBatchInput
	reply chan scalarPublishCloseResult
	// state distinguishes a request that is still queue-owned from one that
	// has entered publication. It is local scheduling state, never a
	// distributed ownership proof.
	state    atomic.Uint32
	finished atomic.Bool
}

const (
	scalarPublishCloseQueued uint32 = iota
	scalarPublishClosePublishing
	scalarPublishCloseDone
	scalarPublishCloseAbandoned
)

type scalarPublishCloseResult struct {
	value any
	err   error
}

func newScalarPublishCloseCoalescer(s *Server) *scalarPublishCloseCoalescer {
	window := s.cfg.PublishCloseCoalesceWindow
	initialPeerWait := true
	if s.cfg.PublishCloseCoalesceAuto {
		window = scalarPublishCloseAutoWindow
		initialPeerWait = false
	}
	co := &scalarPublishCloseCoalescer{
		server:        s,
		ctx:           s.ctx,
		window:        window,
		queue:         make(chan *scalarPublishCloseCall, scalarPublishCloseQueue),
		done:          make(chan struct{}),
		accepting:     true,
		publish:       s.handlePublishCommitCloseInputs,
		publishScalar: nil,
		arrival:       s.cfg.publishCloseArrival,
		admitted:      s.cfg.publishCloseAdmitted,
		workerStart:   s.cfg.publishCloseWorkerStart,
	}
	co.peerWait.Store(initialPeerWait)
	co.publishScalar = func(ctx context.Context, input publishCloseBatchInput) (any, error) {
		return s.handleLegacyDirect(ctx, input.Principal, scalarPublishCloseRequest(input), "direct.publish_commit_close")
	}
	return co
}

// request returns handled=false only when the caller should use the unchanged
// scalar lane because no ownership was transferred. Once a call enters queue,
// only the coalescer delivers its one result; caller cancellation is unknown
// and never triggers fallback or replay.
func (co *scalarPublishCloseCoalescer) request(ctx context.Context, p cluster.Principal, q request) (any, error, bool) {
	if co == nil || ctx == nil {
		return nil, nil, false
	}
	if err := ctx.Err(); err != nil {
		return wholeFileFailure(wholeFileRejected, nil, err), err, true
	}
	call := &scalarPublishCloseCall{
		ctx: ctx,
		input: publishCloseBatchInput{
			Principal: p,
			Session:   q.Session,
			Item: publishCloseBatchItemRequest{
				Handle:   q.Handle,
				Lease:    q.Lease,
				ObjectID: q.ObjectID,
				Receipts: append([]clusterdata.Receipt(nil), q.Receipts...),
			},
		},
		reply: make(chan scalarPublishCloseResult, 1),
	}
	if co.arrival != nil {
		co.arrival()
		if err := ctx.Err(); err != nil {
			return wholeFileFailure(wholeFileRejected, nil, err), err, true
		}
	}

	co.admissionMu.Lock()
	if !co.accepting || co.ctx.Err() != nil {
		co.admissionMu.Unlock()
		err := co.ctx.Err()
		if err == nil {
			err = syscall.ESHUTDOWN
		}
		return wholeFileFailure(wholeFileRejected, nil, err), err, true
	}
	if co.pending.Add(1) > 1 {
		co.peerWait.Store(true)
	}
	select {
	case co.queue <- call:
		co.admissionMu.Unlock()
		if co.admitted != nil {
			co.admitted()
		}
	default:
		co.admissionMu.Unlock()
		// Queue saturation is the only post-entry condition that returns to
		// the scalar lane. No worker owns this call and no queue slot was
		// consumed.
		co.pending.Add(-1)
		return nil, nil, false
	}

	select {
	case result := <-call.reply:
		return result.value, result.err, true
	case <-ctx.Done():
		select {
		case result := <-call.reply:
			return result.value, result.err, true
		default:
		}
		if call.state.CompareAndSwap(scalarPublishCloseQueued, scalarPublishCloseAbandoned) {
			// The worker has not claimed this call for publication. It will
			// skip the exact abandoned entry and cannot publish it later.
			co.finish(call)
			return wholeFileFailure(wholeFileRejected, nil, ctx.Err()), ctx.Err(), true
		}
		// The worker may still be queued, publishing, or already complete.
		// None of those states proves rejection after ownership transferred.
		return wholeFileFailure(wholeFileOutcomeUnknown, nil, ctx.Err()), ctx.Err(), true
	}
}

func (co *scalarPublishCloseCoalescer) run() {
	defer close(co.done)
	if co.workerStart != nil {
		co.workerStart()
	}
	for {
		var first *scalarPublishCloseCall
		select {
		case <-co.ctx.Done():
			co.shutdown()
			return
		case first = <-co.queue:
		}
		group := co.collect(first)
		if len(group) == 0 {
			continue
		}
		if co.ctx.Err() != nil {
			// No group member has entered publication. These outcomes are
			// definite rejections, and shutdown must also settle the queue.
			co.reject(group, syscall.ESHUTDOWN)
			co.shutdown()
			return
		}
		group = co.claim(group)
		if len(group) > 0 {
			co.dispatch(group)
		}
	}
}

// collect gives already-overlapping final requests a very small window to
// assemble. A lone scalar request pays only this bounded scheduling delay; a
// saturated writer set typically has peers queued while the prior publication
// still owns Server.mu.
func (co *scalarPublishCloseCoalescer) collect(first *scalarPublishCloseCall) []*scalarPublishCloseCall {
	group := make([]*scalarPublishCloseCall, 0, maxCreateBatchItems)
	if first != nil {
		group = append(group, first)
	}
	if len(group) >= maxCreateBatchItems || co.window <= 0 || (!co.peerWait.Load() && len(co.queue) == 0) {
		return group
	}
	co.peerWait.Store(true)
	timer := time.NewTimer(co.window)
	defer timer.Stop()
	for len(group) < maxCreateBatchItems {
		select {
		case call := <-co.queue:
			if call != nil {
				group = append(group, call)
			}
		case <-timer.C:
			if len(group) == 1 {
				co.peerWait.Store(false)
			}
			return group
		case <-co.ctx.Done():
			return group
		}
	}
	return group
}

// claim atomically moves every still-live call from queue-owned to publishing
// before any shared range can start. A caller that cancels concurrently either
// abandons the queued entry first (and the worker skips it) or observes the
// publishing state and receives unknown. The worker never publishes an entry
// that already returned a definite cancellation rejection.
func (co *scalarPublishCloseCoalescer) claim(group []*scalarPublishCloseCall) []*scalarPublishCloseCall {
	active := group[:0]
	for _, call := range group {
		if err := call.ctx.Err(); err != nil {
			if call.state.CompareAndSwap(scalarPublishCloseQueued, scalarPublishCloseDone) {
				co.rejectOne(call, err)
			}
			continue
		}
		if !call.state.CompareAndSwap(scalarPublishCloseQueued, scalarPublishClosePublishing) {
			continue
		}
		active = append(active, call)
	}
	return active
}

func (co *scalarPublishCloseCoalescer) dispatch(group []*scalarPublishCloseCall) {
	if len(group) == 1 {
		co.scalar(group[0])
		return
	}
	co.batches.Add(1)
	if size := int64(len(group)); size > co.maxGroup.Load() {
		co.maxGroup.Store(size)
	}
	inputs := make([]publishCloseBatchInput, len(group))
	for index, call := range group {
		inputs[index] = call.input
	}
	result, err := co.publishInputs(co.ctx, inputs)
	if answer, ok := result.(publishCloseBatchReply); ok && len(answer.Items) == len(group) {
		if err == nil && scalarPublishCloseAllRejected(answer) {
			// Every member was refused before the shared range. Re-run each
			// exact caller independently so one stale handle cannot make an
			// unrelated valid file fail and the original per-request errno and
			// closed-handle semantics remain visible.
			co.scalarFallback.Add(1)
			for _, call := range group {
				co.scalar(call)
			}
			return
		}
		for index, call := range group {
			item := answer.Items[index]
			if item.Status == "" {
				item.Status = wholeFileOutcomeUnknown
				item.Message = "whole-file coalesced final omitted its outcome"
				co.enterRecovery()
			}
			co.deliver(call, scalarPublishCloseItemReply(item), err)
		}
		return
	}

	// No valid item-local reply exists. The shared range may have started, so
	// this is indeterminate and must not be decomposed or replayed.
	co.enterRecovery()
	co.unknown(group, errScalarPublishCloseReply, err)
}

func scalarPublishCloseAllRejected(answer publishCloseBatchReply) bool {
	if len(answer.Items) == 0 {
		return false
	}
	for _, item := range answer.Items {
		if item.Status != wholeFileRejected {
			return false
		}
	}
	return true
}

func scalarPublishCloseItemReply(item publishCloseBatchItemResult) reply {
	r := failure(syscall.Errno(item.Errno))
	r.Message = item.Message
	r.Object = item.Object
	r.WholeFileStatus = item.Status
	return r
}

func (co *scalarPublishCloseCoalescer) scalar(call *scalarPublishCloseCall) {
	value, err := co.publishScalarInput(co.ctx, call.input)
	if err != nil {
		co.unknown([]*scalarPublishCloseCall{call}, err, nil)
		return
	}
	co.deliver(call, value, nil)
}

func (co *scalarPublishCloseCoalescer) publishInputs(ctx context.Context, inputs []publishCloseBatchInput) (any, error) {
	if co.publish != nil {
		return co.publish(ctx, inputs)
	}
	if co.server == nil {
		return nil, errScalarPublishCloseReply
	}
	return co.server.handlePublishCommitCloseInputs(ctx, inputs)
}

func (co *scalarPublishCloseCoalescer) publishScalarInput(ctx context.Context, input publishCloseBatchInput) (any, error) {
	if co.publishScalar != nil {
		return co.publishScalar(ctx, input)
	}
	if co.server == nil {
		return nil, errScalarPublishCloseReply
	}
	return co.server.handleLegacyDirect(ctx, input.Principal, scalarPublishCloseRequest(input), "direct.publish_commit_close")
}

func scalarPublishCloseRequest(input publishCloseBatchInput) request {
	return request{
		Session:  input.Session,
		Handle:   input.Item.Handle,
		Lease:    input.Item.Lease,
		ObjectID: input.Item.ObjectID,
		Receipts: append([]clusterdata.Receipt(nil), input.Item.Receipts...),
	}
}

func (co *scalarPublishCloseCoalescer) deliver(call *scalarPublishCloseCall, value any, err error) {
	call.state.Store(scalarPublishCloseDone)
	select {
	case call.reply <- scalarPublishCloseResult{value: value, err: err}:
	default:
	}
	co.finish(call)
}

func (co *scalarPublishCloseCoalescer) finish(call *scalarPublishCloseCall) {
	if call.finished.CompareAndSwap(false, true) {
		co.pending.Add(-1)
	}
}

func (co *scalarPublishCloseCoalescer) rejectOne(call *scalarPublishCloseCall, err error) {
	if err == nil {
		err = syscall.ESHUTDOWN
	}
	co.deliver(call, wholeFileFailure(wholeFileRejected, nil, err), err)
}

func (co *scalarPublishCloseCoalescer) reject(group []*scalarPublishCloseCall, errno syscall.Errno) {
	err := error(errno)
	if errno == 0 {
		err = syscall.EIO
	}
	for _, call := range group {
		co.rejectOne(call, err)
	}
}

func (co *scalarPublishCloseCoalescer) unknown(group []*scalarPublishCloseCall, causes ...error) {
	var cause error
	for _, err := range causes {
		if err != nil {
			cause = errors.Join(cause, err)
		}
	}
	if cause == nil {
		cause = errScalarPublishCloseReply
	}
	cause = errors.Join(clustermeta.ErrIndeterminate, cause)
	for _, call := range group {
		co.deliver(call, wholeFileFailure(wholeFileOutcomeUnknown, nil, cause), cause)
	}
}

func (co *scalarPublishCloseCoalescer) enterRecovery() {
	if co.server != nil {
		co.server.enterCreateLeaseRecovery()
	}
}

func (co *scalarPublishCloseCoalescer) shutdown() {
	co.admissionMu.Lock()
	co.accepting = false
	co.admissionMu.Unlock()

	// Once the worker cancels at most one in-flight group remains its own
	// responsibility. Everything still in the queue definitely never entered
	// publication, so shutdown may reject it without replay.
	for {
		select {
		case call := <-co.queue:
			co.rejectOne(call, syscall.ESHUTDOWN)
		default:
			return
		}
	}
}

var errScalarPublishCloseReply = scalarPublishCloseError("whole-file coalescer returned an invalid batch reply")

type scalarPublishCloseError string

func (e scalarPublishCloseError) Error() string { return string(e) }
