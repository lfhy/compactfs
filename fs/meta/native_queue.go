package meta

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type nativeUpdate struct {
	ctx   context.Context
	fn    func(Tx) error
	done  chan error
	async bool
}

// Update returns the result of a committed callback. Cancellation while waiting
// for queue capacity rejects it; after enqueue it waits for the worker decision.
// The worker can reject a canceled callback before append starts, but accepted
// disk I/O must finish without making a committed mutation look canceled.
func (e *NativeEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if fn == nil {
		return errors.New("nil native metadata transaction")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.lifecycle.RLock()
	defer e.lifecycle.RUnlock()
	if _, err := e.state(); err != nil {
		return err
	}
	update := &nativeUpdate{ctx: ctx, fn: fn, done: make(chan error, 1)}
	if err := e.enqueue(ctx, update); err != nil {
		return err
	}
	return <-update.done
}

// UpdateAsync transfers ownership of an idempotent callback on queue admission.
// Cancellation after admission cannot discard an edit already visible in the
// Namespace RAM view. Callback or I/O failure poisons the engine and its barriers.
func (e *NativeEngine) UpdateAsync(ctx context.Context, fn func(Tx) error) error {
	if fn == nil {
		return errors.New("nil native metadata transaction")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.lifecycle.RLock()
	defer e.lifecycle.RUnlock()
	if _, err := e.state(); err != nil {
		return err
	}
	return e.enqueue(ctx, &nativeUpdate{ctx: ctx, fn: fn, async: true})
}
func (e *NativeEngine) enqueue(ctx context.Context, update *nativeUpdate) error {
	e.pending.Add(1)
	select {
	case e.updates <- update:
		return nil
	case <-ctx.Done():
		e.pending.Add(-1)
		return ctx.Err()
	}
}
func (e *NativeEngine) finishUpdate(update *nativeUpdate, err error) {
	e.pending.Add(-1)
	if update.done != nil {
		update.done <- err
	}
}

// The caller holds lifecycle (read or exclusive), preventing queue close.
// A canceled barrier stops waiting, but does not cancel earlier async work.
func (e *NativeEngine) flushQueue(ctx context.Context) error {
	update := &nativeUpdate{ctx: ctx, fn: func(Tx) error { return nil }, done: make(chan error, 1)}
	if err := e.enqueue(ctx, update); err != nil {
		return err
	}
	select {
	case err := <-update.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (e *NativeEngine) updateLoop() {
	defer close(e.writerDone)
	for first := range e.updates {
		updates := []*nativeUpdate{first}
		// A synchronous first request drains what is already queued and never
		// waits for a batch timer. A later synchronous request ends collection.
		if !first.async {
			for len(updates) < 256 {
				select {
				case next, ok := <-e.updates:
					if !ok {
						goto commit
					}
					updates = append(updates, next)
				default:
					goto commit
				}
			}
		} else {
			timer := time.NewTimer(e.batchWindow)
		collect:
			for len(updates) < 256 {
				select {
				case next, ok := <-e.updates:
					if !ok {
						break collect
					}
					updates = append(updates, next)
					if !next.async {
						break collect
					}
				case <-timer.C:
					break collect
				}
			}
			timer.Stop()
		}
	commit:
		e.commitUpdates(updates)
	}
}

type nativePreparedBatch struct {
	ops   []nativeMutation
	bytes int
}

// Retain only a small descriptor buffer between callbacks of one prepare
// attempt. Larger callbacks keep the normal transaction limits, but must not
// leave their large scratch allocation attached to subsequent small callbacks.
const nativePreparedOpsRetainLimit = 64

// prepareUpdates does no I/O. Callback-local overlays retain the original
// per-transaction limits even when a whole group needs several bounded frames.
// A failed synchronous callback is removed and the remaining idempotent
// callbacks are retried against the same live root. Async failure is fatal.
func (e *NativeEngine) prepareUpdates(root *nativeNode, updates []*nativeUpdate) ([]nativePreparedBatch, *nativeNode, *nativeUpdate, error) {
	var batches []nativePreparedBatch
	batch := nativePreparedBatch{bytes: 4}
	// Tx is callback-scoped, so a single attempt can reuse its object and small
	// ops scratch. Each completed callback has already copied its descriptors
	// into batch.ops before the next callback clears the scratch. Values stay
	// immutable and owned by the prepared frames/tree; clear only releases the
	// scratch references. No object or backing array is pooled across attempts.
	var tx nativeWriteTx
	for _, update := range updates {
		ctx := update.ctx
		if update.async {
			ctx = context.WithoutCancel(ctx)
		} else if err := ctx.Err(); err != nil {
			return nil, nil, update, err
		}
		if cap(tx.ops) > nativePreparedOpsRetainLimit {
			tx.ops = nil
		} else {
			clear(tx.ops)
			tx.ops = tx.ops[:0]
		}
		tx.nativeReadTx = nativeReadTx{root: root, ctx: ctx}
		tx.bytes = 4
		// owner deliberately survives, including a preceding read-only callback's
		// iterator freeze. A retry calls prepareUpdates with a fresh entire Tx.
		if err := update.fn(&tx); err != nil {
			return nil, nil, update, err
		}
		if !update.async {
			if err := ctx.Err(); err != nil {
				return nil, nil, update, err
			}
		}
		if len(batch.ops) > 0 && (batch.bytes+tx.bytes-4 > e.frameBudget || len(batch.ops)+len(tx.ops) > nativeMaxOperations) {
			batches = append(batches, batch)
			batch = nativePreparedBatch{bytes: 4}
		}
		root = tx.root
		batch.ops = append(batch.ops, tx.ops...)
		batch.bytes += tx.bytes - 4
	}
	if len(batch.ops) > 0 {
		batches = append(batches, batch)
	}
	return batches, root, nil, nil
}
func (e *NativeEngine) commitUpdates(updates []*nativeUpdate) {
	e.writer.Lock()
	defer e.writer.Unlock()
	root, err := e.state()
	if err != nil {
		for _, update := range updates {
			e.finishUpdate(update, err)
		}
		return
	}
	pending := updates
	for len(pending) > 0 {
		batches, finalRoot, failed, err := e.prepareUpdates(root, pending)
		if failed == nil && err == nil {
			if uint64(len(batches)) > ^uint64(0)-e.seq {
				err = e.poison(errors.New("native metadata transaction sequence exhausted"))
			}
			// Encode and append one bounded frame at a time. Keeping every
			// encoded frame would multiply the format's 128MiB bound by the
			// callback count. Prepared immutable values are not encoded twice.
			for index, batch := range batches {
				if err != nil {
					break
				}
				var frame []byte
				frame, err = nativeEncodeFrame(e.seq+uint64(index)+1, batch.ops)
				if err != nil {
					err = e.poison(err)
					break
				}
				if index == 0 {
					// Encoding the first large frame can take time. Cancellation
					// is checked one final time before append acceptance, then
					// never consulted while writing the accepted frame group.
					for _, update := range pending {
						if !update.async {
							if err = update.ctx.Err(); err != nil {
								failed = update
								break
							}
						}
					}
					if failed != nil {
						break
					}
				}
				if err = nativeWriteFull(e.file, frame); err != nil {
					err = e.poison(fmt.Errorf("append transaction batch: %w", err))
					break
				}
			}
			if failed == nil {
				if err == nil && len(batches) == 0 {
					// A no-op synchronous callback still observes cancellation,
					// but must not manufacture an empty WAL frame.
					for _, update := range pending {
						if !update.async {
							if err = update.ctx.Err(); err != nil {
								failed = update
								break
							}
						}
					}
				}
				if failed == nil {
					if err == nil && len(batches) > 0 && e.policy == SyncAlways {
						if err = e.file.Sync(); err != nil {
							err = e.poison(fmt.Errorf("sync transaction batch: %w", err))
						}
					}
					if err == nil && len(batches) > 0 {
						e.seq += uint64(len(batches))
						e.mu.Lock()
						e.root = finalRoot
						e.mu.Unlock()
					}
					for _, update := range pending {
						e.finishUpdate(update, err)
					}
					return
				}
			}
		}
		if failed.async {
			err = e.poison(fmt.Errorf("accepted async callback: %w", err))
			for _, update := range pending {
				e.finishUpdate(update, err)
			}
			return
		}
		e.finishUpdate(failed, err)
		for index, update := range pending {
			if update == failed {
				pending = append(pending[:index], pending[index+1:]...)
				break
			}
		}
	}
}
