package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

const metaFileGateLimit = 64

var errMetaFileGateClosed = errors.New("Meta Files gate is closed")

// metaFileGate only groups fresh admission checks. Every round is sealed before
// gate starts; a request arriving after that cut always needs another round.
// It retains neither successful proof nor errors between rounds.
type metaFileGate struct {
	ctx    context.Context
	cancel context.CancelFunc
	gate   func(context.Context) error
	done   chan struct{}
	wake   chan struct{}

	mu       sync.Mutex
	sealed   bool
	queue    [metaFileGateLimit]*metaFileGateRequest
	queued   int
	active   int
	space    chan struct{}
	attempts uint64
	calls    uint64
	requests uint64
	maxGroup uint64
}

type metaFileGateRequest struct {
	ctx  context.Context
	done chan error
}

// These are local scheduling diagnostics, including failed attempts. They do
// not describe a durable cut, quorum proof, or an authorization cache.
type metaFileGateStats struct {
	Attempts uint64 `json:"attempts"`
	Calls    uint64 `json:"calls"`
	Requests uint64 `json:"requests"`
	MaxGroup uint64 `json:"max_group"`
	Queued   int    `json:"queued"`
	Active   int    `json:"active"`
	Limit    int    `json:"limit"`
}

func newMetaFileGate(serviceCtx context.Context, gate func(context.Context) error) *metaFileGate {
	ctx, cancel := context.WithCancel(serviceCtx)
	g := &metaFileGate{
		ctx: ctx, cancel: cancel, gate: gate,
		done: make(chan struct{}), wake: make(chan struct{}, 1), space: make(chan struct{}),
	}
	go g.run()
	return g
}

func (g *metaFileGate) Stats() metaFileGateStats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return metaFileGateStats{Attempts: g.attempts, Calls: g.calls, Requests: g.requests, MaxGroup: g.maxGroup, Queued: g.queued, Active: g.active, Limit: metaFileGateLimit}
}

func (g *metaFileGate) Do(ctx context.Context) error {
	first := true
	for {
		g.mu.Lock()
		if first {
			g.attempts++
			first = false
		}
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
		if g.sealed || g.ctx.Err() != nil {
			g.mu.Unlock()
			return errMetaFileGateClosed
		}
		if g.queued < len(g.queue) {
			// Full-queue callers retain only their original RPC stack. Allocate
			// a request and its result channel only after obtaining queue space.
			request := &metaFileGateRequest{ctx: ctx, done: make(chan error, 1)}
			g.queue[g.queued] = request
			g.queued++
			g.signalLocked()
			g.mu.Unlock()
			select {
			case err := <-request.done:
				if canceled := ctx.Err(); canceled != nil {
					return canceled
				}
				if g.ctx.Err() != nil {
					return errMetaFileGateClosed
				}
				return err
			case <-ctx.Done():
				// Admission creates no token or other caller-owned durable
				// outcome. The worker still consumes and releases this slot.
				return ctx.Err()
			case <-g.ctx.Done():
				return errMetaFileGateClosed
			}
		}
		space := g.space
		g.mu.Unlock()
		select {
		case <-space:
		case <-ctx.Done():
			return ctx.Err()
		case <-g.ctx.Done():
			return errMetaFileGateClosed
		}
	}
}

// Close seals admission and cancels active work, but never abandons a gate that
// ignores cancellation. A timed-out caller can retry Close to join that worker.
func (g *metaFileGate) Close(ctx context.Context) error {
	g.mu.Lock()
	if !g.sealed {
		g.sealed = true
		g.cancel()
		g.notifySpaceLocked()
		g.signalLocked()
	}
	g.mu.Unlock()
	select {
	case <-g.done:
		return nil
	default:
	}
	select {
	case <-g.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *metaFileGate) signalLocked() {
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

func (g *metaFileGate) notifySpaceLocked() {
	close(g.space)
	g.space = make(chan struct{})
}

func (g *metaFileGate) run() {
	defer close(g.done)
	var selected [metaFileGateLimit]*metaFileGateRequest
	for {
		g.mu.Lock()
		if g.sealed || g.ctx.Err() != nil {
			g.sealed = true
			for i := 0; i < g.queued; i++ {
				g.queue[i].done <- errMetaFileGateClosed
				g.queue[i] = nil
			}
			g.queued = 0
			g.notifySpaceLocked()
			g.mu.Unlock()
			return
		}
		if g.queued == 0 {
			g.mu.Unlock()
			select {
			case <-g.wake:
			case <-g.ctx.Done():
			}
			continue
		}
		// This is the round's admission cut. Never add a later arrival to
		// selected, including while the underlying gate publishes its proof.
		count := g.queued
		copy(selected[:count], g.queue[:count])
		clear(g.queue[:count])
		g.queued = 0
		g.active = count
		g.notifySpaceLocked()
		g.mu.Unlock()

		g.apply(selected[:count])
		clear(selected[:count])
		g.mu.Lock()
		g.active = 0
		g.mu.Unlock()
	}
}

func (g *metaFileGate) apply(requests []*metaFileGateRequest) {
	ctx, cancel := context.WithCancel(g.ctx)
	defer cancel()
	var remaining atomic.Int64
	var stops [metaFileGateLimit]func() bool
	var admitted [metaFileGateLimit]bool
	live := 0
	for i, request := range requests {
		if request.ctx.Err() == nil {
			admitted[i] = true
			live++
		}
	}
	remaining.Store(int64(live))
	// Only the service lifetime and cancellation of every selected live
	// caller can cancel this round. The first caller owns no shared context.
	for i, request := range requests {
		if !admitted[i] {
			continue
		}
		stops[i] = context.AfterFunc(request.ctx, func() {
			if remaining.Add(-1) == 0 {
				cancel()
			}
		})
	}
	defer func() {
		for _, stop := range stops {
			if stop != nil {
				stop()
			}
		}
	}()
	var err error
	if live > 0 {
		g.mu.Lock()
		g.calls++
		g.requests += uint64(live)
		if uint64(live) > g.maxGroup {
			g.maxGroup = uint64(live)
		}
		g.mu.Unlock()
		err = invokeMetaFileGate(ctx, g.gate)
	}
	for _, request := range requests {
		result := err
		if canceled := request.ctx.Err(); canceled != nil {
			result = canceled
		} else if g.ctx.Err() != nil {
			result = errMetaFileGateClosed
		}
		request.done <- result
	}
}

func invokeMetaFileGate(ctx context.Context, gate func(context.Context) error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("Meta Files gate panic: %v", recovered)
		}
	}()
	if gate == nil {
		return errors.New("Meta Files gate callback is nil")
	}
	return gate(ctx)
}
