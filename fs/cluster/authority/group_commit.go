package authority

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrGroupCommitClosed is returned to a caller whose plan was queued for a
// shared proposal when the Authority closed before that proposal was built. It
// is a definite pre-proposal error: no command of that caller was proposed.
var ErrGroupCommitClosed = errors.New("authority group commit is closed")

// ErrGroupCommitDomainConflict is a definite pre-proposal refusal: another
// caller in the same shared range already planned the same authority domain.
// Domain prepares read the applied state, so merging two callers of one domain
// would let the first application invalidate the second caller's plan.
// TransactBatch retries such a caller in its own range; no command of the
// refused caller was proposed, so the retry cannot duplicate a mutation.
var ErrGroupCommitDomainConflict = errors.New("authority group commit callers share a domain")

// maxGroupCommitWindow bounds the scheduling delay a caller may accept to join
// a shared proposal. It never changes consistency, only admission latency.
const maxGroupCommitWindow = 100 * time.Millisecond

// groupRequest is one caller's ordered command plan waiting for a shared
// proposal. It is scheduling state only: lease/CAS admission, journal entries,
// per-command Apply, Sync and the confirmation boundary stay exactly as in the
// scalar path. state lets a caller that gives up tell the collector whether its
// plan can still be proposed:
//
//	0 queued      - the caller may still abandon it as a definite error;
//	1 collected   - the caller can no longer prove its plan is unused;
//	2 proposed    - the range may be in flight; only an indeterminate outcome
//	                is honest for a caller that stops waiting.
type groupRequest struct {
	ctx     context.Context
	prepare PrepareDomainBatchFunc
	mint    bool
	domains []string
	state   atomic.Int32
	done    chan batchCallerOutcome
}

// groupCommitter coalesces independent callers' ordered command plans into one
// weighted Raft proposal. It never merges their identities or applied state:
// sequences, entries, results and errors stay per caller, and every caller
// returns only after the whole shared range applied locally. Disabled unless
// EnableGroupCommit was called on a weighted Authority.
type groupCommitter struct {
	a      *Authority
	window time.Duration
	max    int
	queue  chan *groupRequest
	quit   chan struct{}
	done   chan struct{}
	mu     sync.Mutex
	closed bool
}

// EnableGroupCommit installs the optional cross-caller proposal coalescer. The
// window is the maximum time the collector waits for additional callers after
// the first one arrives; it bounds scheduling latency, never consistency. Only
// the weighted Raft engine has an explicit durable ordered range, so HashiCorp
// and paired authorities reject the capability instead of emulating it.
func (a *Authority) EnableGroupCommit(window time.Duration, maxCallers int) error {
	if a == nil {
		return errors.New("authority group commit requires an open authority")
	}
	if !a.cfg.Weighted {
		return errors.New("authority group commit requires the weighted raft engine")
	}
	if window <= 0 || window > maxGroupCommitWindow {
		return errors.New("authority group commit window must be positive and at most 100ms")
	}
	if maxCallers < 2 || maxCallers > MaxTransactBatchEntries {
		return errors.New("authority group commit caller limit must be 2..MaxTransactBatchEntries")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return errors.New("authority is closed")
	}
	if a.group.Load() != nil {
		return errors.New("authority group commit is already enabled")
	}
	g := &groupCommitter{
		a:      a,
		window: window,
		max:    maxCallers,
		queue:  make(chan *groupRequest, maxCallers*4),
		quit:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	a.group.Store(g)
	go g.run()
	return nil
}

func (a *Authority) groupCommit() *groupCommitter {
	if a == nil {
		return nil
	}
	return a.group.Load()
}

// stopGroupCommit rejects new callers, lets one already-collected batch finish
// and fails everything still queued. It runs before Close takes the proposal
// gate so no shared range can start after the Authority began closing.
func (a *Authority) stopGroupCommit() {
	g := a.groupCommit()
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	close(g.quit)
	g.mu.Unlock()
	<-g.done
}

func (g *groupCommitter) submit(ctx context.Context, prepare PrepareDomainBatchFunc, mint bool) ([]Result, *PostCommitProof, error) {
	return g.submitHinted(ctx, nil, prepare, mint)
}

func (g *groupCommitter) submitHinted(ctx context.Context, domains []string, prepare PrepareDomainBatchFunc, mint bool) ([]Result, *PostCommitProof, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	req := &groupRequest{ctx: ctx, prepare: prepare, mint: mint, domains: domains, done: make(chan batchCallerOutcome, 1)}
	queued, err := g.enqueue(req)
	if err != nil {
		return nil, nil, err
	}
	if !queued {
		// A full collector queue is backpressure, not an admission failure.
		// This caller runs its own single-caller proposal; the shared gate and
		// the ordinary confirmation boundary are unchanged.
		out := g.a.transactBatchMany(ctx, []batchCaller{{ctx: ctx, prepare: prepare, mint: mint, domains: domains}})
		return out[0].results, out[0].proof, out[0].err
	}
	select {
	case out := <-req.done:
		if errors.Is(out.err, ErrGroupCommitDomainConflict) {
			if len(domains) == 0 {
				// Unhinted prepare is documented as at-most-once. It already
				// ran in the shared range, so the collector cannot call it
				// again; return the definite pre-proposal refusal.
				return out.results, out.proof, out.err
			}
			// A hinted caller is refused before prepare, so running it alone
			// now invokes prepare exactly once and preserves the scalar
			// prepare/apply/confirmation contract.
			single := g.a.transactBatchMany(ctx, []batchCaller{{ctx: ctx, prepare: prepare, mint: mint, domains: domains}})
			return single[0].results, single[0].proof, single[0].err
		}
		return out.results, out.proof, out.err
	case <-ctx.Done():
		if req.state.CompareAndSwap(0, 3) {
			// Still queued: the collector will skip it, so nothing of this
			// caller can be proposed and the ctx error is definite.
			return nil, nil, ctx.Err()
		}
		return nil, nil, errors.Join(ErrIndeterminate, ctx.Err())
	}
}

func (g *groupCommitter) enqueue(req *groupRequest) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false, ErrGroupCommitClosed
	}
	select {
	case g.queue <- req:
		return true, nil
	default:
		return false, nil
	}
}

func (g *groupCommitter) run() {
	defer close(g.done)
	for {
		var first *groupRequest
		select {
		case first = <-g.queue:
			if hook := g.a.groupFirstHook; hook != nil {
				hook()
			}
		case <-g.quit:
			g.failQueued()
			return
		}
		batch := []*groupRequest{first}
		timer := time.NewTimer(g.window)
	collect:
		for len(batch) < g.max {
			select {
			case req := <-g.queue:
				batch = append(batch, req)
			case <-timer.C:
				break collect
			case <-g.quit:
				timer.Stop()
				// Entries collected before Close remain ordinary proposals;
				// they were admitted before the close boundary.
				g.execute(batch)
				g.failQueued()
				return
			}
		}
		timer.Stop()
		g.execute(batch)
	}
}

func (g *groupCommitter) execute(batch []*groupRequest) {
	active := make([]*groupRequest, 0, len(batch))
	callers := make([]batchCaller, 0, len(batch))
	for _, req := range batch {
		if err := req.ctx.Err(); err != nil {
			g.complete(req, batchCallerOutcome{err: err})
			continue
		}
		if !req.state.CompareAndSwap(0, 1) {
			continue
		}
		active = append(active, req)
		callers = append(callers, batchCaller{ctx: req.ctx, prepare: req.prepare, mint: req.mint, domains: req.domains})
	}
	if len(callers) == 0 {
		return
	}
	for _, req := range active {
		req.state.Store(2)
	}
	out := g.a.transactBatchMany(context.Background(), callers)
	for i, req := range active {
		g.complete(req, out[i])
	}
}

func (g *groupCommitter) complete(req *groupRequest, out batchCallerOutcome) {
	select {
	case req.done <- out:
	default:
	}
}

func (g *groupCommitter) failQueued() {
	for {
		select {
		case req := <-g.queue:
			g.complete(req, batchCallerOutcome{err: ErrGroupCommitClosed})
		default:
			return
		}
	}
}
