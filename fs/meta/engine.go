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

// DurableReplicatedCommitter is an optional capability for an engine whose
// successful Update was applied through ApplyReplication. A true result is
// constructor/config-stable for the engine lifetime, not a per-call success
// flag: the deterministic edits and native replay marker were committed by one
// base Update, and every successful Apply, including an idempotent replay of an
// already-recorded sequence, completed the base Syncer.Sync before returning.
//
// The guarantee also requires every successful Update to use ApplyReplication
// and no AsyncUpdater (or no accepted asynchronous mutation) to remain
// unsynchronized when the caller observes a successful Update. The capability
// alone never reports whether an individual proposal committed.
//
// This proves durability only for that successful Update and marker; it does
// not imply that a later Sync or Barrier is redundant. Those operations may
// additionally check health, queued writes, leadership, cancellation, or new
// I/O errors. In particular, a read Barrier does not generally perform the
// checks or fsync of Sync. Callers must preserve all relevant later boundaries
// independently. Standalone engines, unknown wrappers, and engines whose base
// cannot force durable state must not advertise the capability. A failed Sync,
// leader/term loss, or indeterminate result never creates durable success;
// retries must re-establish native Sync rather than short-circuit before it.
// Tests using a fake Syncer validate branch selection, not physical durability;
// that requires a real Syncer-backed Authority and Bolt/Pebble/native engine.
type DurableReplicatedCommitter interface {
	DurableReplicatedCommit() bool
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
