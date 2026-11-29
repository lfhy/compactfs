package files

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

// Preserve part of the existing cleanup deadline for an independent attempt
// when no new acquisition arrives. This never extends that original deadline.
const leaseTurnoverFlushReserve = time.Second

// leaseTurnover lends only completed plans' cleanup tokens to a new acquisition.
// The existing single cleanup worker owns at most one pending batch and keeps
// every permit/task count until that batch finishes. A borrower removes the
// batch under mu, then performs all Authority work outside local mutexes.
type leaseTurnover struct {
	mu        sync.Mutex
	pending   *turnoverCleanup
	flushNext bool
	sealed    bool
	leases    WriterLeases
	cleanup   batchWriterLeases
	acquire   LeaseAcquireAfterRelease
}

type turnoverCleanup struct {
	ctx      context.Context
	records  []writerlease.Record
	flush    chan struct{}
	returned chan struct{}
	err      error // published by closing returned
	retry    bool  // returned definite failures belong to the original worker
	flushed  bool  // protected by leaseTurnover.mu
}

func (c *leaseTurnover) ReleaseBatch(ctx context.Context, records []writerlease.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) <= leaseTurnoverFlushReserve || len(records) >= writerlease.MaxReleaseBatch {
		return c.release(ctx, records)
	}
	batch := &turnoverCleanup{
		ctx: ctx, records: append([]writerlease.Record(nil), records...),
		flush: make(chan struct{}), returned: make(chan struct{}),
	}
	c.mu.Lock()
	if c.sealed || c.flushNext || c.pending != nil {
		c.flushNext = false
		c.mu.Unlock()
		return c.release(ctx, records)
	}
	c.pending = batch
	c.mu.Unlock()
	timer := time.NewTimer(time.Until(deadline.Add(-leaseTurnoverFlushReserve)))
	defer timer.Stop()
	select {
	case <-batch.returned:
	case <-batch.flush:
	case <-timer.C:
	case <-ctx.Done():
	}
	c.mu.Lock()
	owned := c.pending == batch
	if owned {
		c.pending = nil
	}
	c.mu.Unlock()
	if owned {
		return c.release(ctx, batch.records)
	}
	// A borrower may own the tokens after our context expired. Its call was
	// linked to this same context and must join before the worker reuses bytes
	// or returns the original permits/task counts. Definite failures return
	// cleanup to this worker, so a canceled new caller never waits for it.
	<-batch.returned
	if batch.retry {
		return c.release(ctx, batch.records)
	}
	return batch.err
}

func (c *leaseTurnover) Acquire(ctx context.Context, req writerlease.Request) (writerlease.Record, error) {
	if err := ctx.Err(); err != nil {
		return writerlease.Record{}, err
	}
	c.mu.Lock()
	batch := c.pending
	if batch != nil && !batch.flushed && batch.ctx.Err() == nil {
		c.pending = nil
	} else {
		batch = nil
	}
	c.mu.Unlock()
	if batch == nil {
		return c.leases.Acquire(ctx, req)
	}
	// WithDeadline preserves the earlier of the new caller's deadline and the
	// old cleanup deadline. AfterFunc also links explicit old-context cancel.
	deadline, _ := batch.ctx.Deadline()
	call, cancel := context.WithDeadline(ctx, deadline)
	stop := context.AfterFunc(batch.ctx, cancel)
	// An explicit old cancellation can precede AfterFunc scheduling. Reject
	// that known cancellation before invoking any combined Authority work.
	if batch.ctx.Err() != nil {
		cancel()
	}
	var record writerlease.Record
	err := call.Err()
	if err == nil {
		record, err = c.acquireSafely(call, req, batch.records)
	}
	stop()
	cancel()
	// Only a definite pre-proposal failure leaves cleanup eligible for an
	// independent attempt. Return it to the original worker and its context;
	// neither new-caller cancellation nor a panic may implicitly replay it.
	batch.retry = err != nil && !errors.Is(err, authority.ErrIndeterminate)
	batch.err = err
	close(batch.returned)
	return record, err
}

func (c *leaseTurnover) acquireSafely(ctx context.Context, req writerlease.Request, records []writerlease.Record) (record writerlease.Record, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errors.Join(authority.ErrIndeterminate, fmt.Errorf("combined lease acquisition panic: %v", recovered))
		}
	}()
	return c.acquire(ctx, req, records)
}

func (c *leaseTurnover) release(ctx context.Context, records []writerlease.Record) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("lease cleanup panic: %v", recovered)
		}
	}()
	return c.cleanup.ReleaseBatch(ctx, records)
}

// flush requests an independent attempt without waiting for Authority work.
// If the worker has not registered the next batch yet, the one-shot hint makes
// that batch immediate. A full permit budget must not wait for a new permit.
func (c *leaseTurnover) flush() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending != nil {
		if !c.pending.flushed {
			close(c.pending.flush)
			c.pending.flushed = true
		}
	} else {
		c.flushNext = true
	}
}

func (c *leaseTurnover) seal() {
	c.mu.Lock()
	c.sealed = true
	if c.pending != nil && !c.pending.flushed {
		close(c.pending.flush)
		c.pending.flushed = true
	}
	c.mu.Unlock()
}

func (s *Server) acquireDirectLease(ctx context.Context, req writerlease.Request) (writerlease.Record, error) {
	if s.leaseTurnover != nil {
		return s.leaseTurnover.Acquire(ctx, req)
	}
	return s.cfg.Leases.Acquire(ctx, req)
}

func (s *Server) flushLeaseCleanup() {
	if s.leaseTurnover != nil {
		s.leaseTurnover.flush()
	}
}
