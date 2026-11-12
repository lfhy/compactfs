package meta

import (
	"context"
	"errors"
)

var ErrNotFound = errors.New("metadata record not found")

// ReadTx is a read-only transaction over named binary buckets. A transaction is
// valid only during its Engine callback and must not be retained or used from
// concurrent goroutines. Get returns owned bytes; ForEach arguments are borrowed
// for that invocation of its callback.
type ReadTx interface {
	Get(bucket, key []byte) ([]byte, error)
	ForEach(bucket, prefix []byte, fn func(key, value []byte) error) error
}

// Tx is an atomic read/write metadata transaction with the same lifetime as
// ReadTx. Keep Put inputs unchanged until the Engine callback returns.
type Tx interface {
	ReadTx
	Put(bucket, key, value []byte) error
	Delete(bucket, key []byte) error
}

// Engine is the extension point for metadata persistence. Implementations may
// be append-only local logs, embedded databases, or remote transactional
// stores. Values are binary records; the namespace layer owns their encoding.
type Engine interface {
	View(ctx context.Context, fn func(ReadTx) error) error
	Update(ctx context.Context, fn func(Tx) error) error
	Close() error
}

// Syncer is implemented by engines that can force their durable state.
type Syncer interface {
	Sync(ctx context.Context) error
}

// AsyncUpdater accepts an atomic metadata mutation without waiting for the
// storage commit. Callers use Sync as the durability barrier. The function must
// remain idempotent because a grouped implementation may retry a batch after a
// different callback fails.
type AsyncUpdater interface {
	UpdateAsync(ctx context.Context, fn func(Tx) error) error
}

// Compactor is implemented by engines that can asynchronously reclaim old
// log records without changing the namespace API.
type Compactor interface {
	Compact(ctx context.Context) error
	CompactAsync(ctx context.Context) <-chan error
}
