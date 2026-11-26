package data

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	inventoryBatchQueueSize = 256
	inventoryBatchMax       = 256
	inventoryBatchWindow    = time.Millisecond
)

var errInventoryBatchClosed = errors.New("data inventory writer is closed")

// inventoryBatcher groups only the local catalog transaction. Each submitted
// operation waits for the single bbolt Update (and its configured sync policy)
// to finish before its caller can publish a receipt. It does not group object
// payload fsyncs, RF3 receipts, Meta commits, or any distributed operation.
type inventoryBatcher struct {
	db            *bolt.DB
	protectionTTL time.Duration
	queue         chan *inventoryUpdate
	stop          chan struct{}
	done          chan struct{}
	batchWindow   time.Duration
}

type inventoryUpdate struct {
	d         Descriptor
	durableAt time.Time
	renew     bool
	done      chan inventoryResult
}

type inventoryResult struct {
	protectedUntil time.Time
	err            error
}

func newInventoryBatcher(db *bolt.DB, protectionTTL time.Duration) *inventoryBatcher {
	b := &inventoryBatcher{
		db:            db,
		protectionTTL: protectionTTL,
		queue:         make(chan *inventoryUpdate, inventoryBatchQueueSize),
		stop:          make(chan struct{}),
		done:          make(chan struct{}),
		batchWindow:   inventoryBatchWindow,
	}
	go b.updateLoop()
	return b
}

func (b *inventoryBatcher) submit(ctx context.Context, d Descriptor, durableAt time.Time, renew bool) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	update := &inventoryUpdate{d: d, durableAt: durableAt, renew: renew, done: make(chan inventoryResult, 1)}
	select {
	case b.queue <- update:
	case <-b.stop:
		return time.Time{}, errInventoryBatchClosed
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	}
	// Once queued, the catalog write is still required for descriptor-first
	// protection even when the request context is canceled. Returning early
	// could leave a durable descriptor without its GC intent.
	result := <-update.done
	return result.protectedUntil, result.err
}

func (b *inventoryBatcher) close() error {
	select {
	case <-b.done:
		return nil
	default:
	}
	close(b.stop)
	<-b.done
	return nil
}

func (b *inventoryBatcher) updateLoop() {
	defer close(b.done)
	for {
		var first *inventoryUpdate
		select {
		case first = <-b.queue:
		case <-b.stop:
			b.drain()
			return
		}
		b.commit(b.collect(first))
	}
}

func (b *inventoryBatcher) collect(first *inventoryUpdate) []*inventoryUpdate {
	updates := make([]*inventoryUpdate, 1, inventoryBatchMax)
	updates[0] = first
	// A singleton has no other local catalog work to group. Commit it now
	// instead of sleeping for a window that cannot improve batching. Once a
	// second update is already queued, retain the bounded window below so
	// concurrent PUTs still share one bbolt transaction.
	select {
	case second := <-b.queue:
		updates = append(updates, second)
	default:
		return updates
	}
	timer := time.NewTimer(b.batchWindow)
	defer timer.Stop()
	for len(updates) < inventoryBatchMax {
		select {
		case update := <-b.queue:
			updates = append(updates, update)
		case <-timer.C:
			return updates
		case <-b.stop:
			for len(updates) < inventoryBatchMax {
				select {
				case update := <-b.queue:
					updates = append(updates, update)
				default:
					return updates
				}
			}
		}
	}
	return updates
}

func (b *inventoryBatcher) drain() {
	for {
		select {
		case first := <-b.queue:
			b.commit(b.collect(first))
		default:
			return
		}
	}
}

func (b *inventoryBatcher) commit(updates []*inventoryUpdate) {
	protected := make([]time.Time, len(updates))
	err := b.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(inventoryObjects)
		if bucket == nil {
			return errors.New("data inventory bucket is missing")
		}
		for i, update := range updates {
			key := []byte(update.d.ObjectID)
			info := ObjectInfo{
				Descriptor:     update.d,
				DurableAt:      update.durableAt,
				ProtectedUntil: time.Now().UTC().Add(b.protectionTTL),
			}
			if old := bucket.Get(key); old != nil {
				var existing ObjectInfo
				if json.Unmarshal(old, &existing) != nil || existing.Descriptor != update.d {
					return ErrIntegrity
				}
				if !update.renew {
					protected[i] = existing.ProtectedUntil
					continue
				}
				info.DurableAt = existing.DurableAt
			}
			if info.DurableAt.IsZero() {
				info.DurableAt = time.Now().UTC()
			}
			protected[i] = info.ProtectedUntil
			encoded, err := json.Marshal(info)
			if err != nil {
				return err
			}
			if err := bucket.Put(key, encoded); err != nil {
				return err
			}
		}
		return nil
	})
	for i, update := range updates {
		update.done <- inventoryResult{protectedUntil: protected[i], err: err}
	}
}
