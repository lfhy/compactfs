package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/lfhy/compactfs/utils"
)

// BoltOptions controls the embedded B+tree metadata store. SyncInterval has
// the same durability boundary as LogOptions: commits are written immediately
// but fsync is coalesced until the interval expires or Sync is called.
type BoltOptions struct {
	Mode            os.FileMode
	Timeout         time.Duration
	SyncPolicy      SyncPolicy
	SyncInterval    time.Duration
	InitialMmapSize int
}

// BoltEngine stores each metadata key as a native bbolt B+tree record. Startup
// loads the live keyspace directly rather than replaying operation history.
type BoltEngine struct {
	lifecycle   sync.RWMutex
	syncMu      sync.Mutex
	writeMu     sync.Mutex
	writeErr    error
	closed      bool
	db          *bolt.DB
	fileSync    func() error
	policy      SyncPolicy
	interval    time.Duration
	cancel      context.CancelFunc
	done        chan struct{}
	updates     chan *boltUpdate
	writerDone  chan struct{}
	batchWindow time.Duration
	pending     atomic.Int64
	// commitSeq advances after every successful bbolt transaction. A file sync
	// covers exactly the commits it observed; when no commit happened since the
	// last successful sync, the database bytes are already durable.
	commitSeq atomic.Uint64
	syncedSeq atomic.Uint64
}

type boltUpdate struct {
	ctx   context.Context
	fn    func(Tx) error
	done  chan error
	async bool
}

// OpenBolt opens or creates an embedded metadata database.
func OpenBolt(path string, options BoltOptions) (*BoltEngine, error) {
	if path == "" {
		return nil, errors.New("metadata database path is empty")
	}
	if options.Mode == 0 {
		options.Mode = 0o600
	}
	if options.Timeout <= 0 {
		options.Timeout = time.Second
	}
	if options.SyncPolicy == 0 {
		options.SyncPolicy = SyncInterval
	}
	if options.SyncInterval <= 0 {
		options.SyncInterval = 50 * time.Millisecond
	}
	if err := utils.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create metadata directory: %w", err)
	}
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)
	if statErr != nil && !created {
		return nil, fmt.Errorf("inspect metadata database: %w", statErr)
	}
	db, err := bolt.Open(path, options.Mode, &bolt.Options{
		Timeout: options.Timeout,
		NoSync:  options.SyncPolicy != SyncAlways,
		// Rebuilding free pages on open is much cheaper than copying the
		// growing freelist on every metadata transaction. bbolt reconstructs
		// it from the B+tree when NoFreelistSync is enabled.
		NoFreelistSync:  true,
		NoStatistics:    true,
		FreelistType:    bolt.FreelistMapType,
		InitialMmapSize: options.InitialMmapSize,
	})
	if err != nil {
		return nil, fmt.Errorf("open metadata database: %w", err)
	}
	if created {
		if err := utils.SyncDir(filepath.Dir(path)); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("persist metadata database directory entry: %w", err)
		}
	}
	engine := &BoltEngine{
		db:          db,
		fileSync:    db.Sync,
		policy:      options.SyncPolicy,
		interval:    options.SyncInterval,
		done:        make(chan struct{}),
		updates:     make(chan *boltUpdate, 512),
		writerDone:  make(chan struct{}),
		batchWindow: 1 * time.Millisecond,
	}
	// Force the first explicit Sync to issue a real file sync even if no user
	// commit preceded it (bbolt may still have metadata from Open).
	engine.syncedSeq.Store(^uint64(0))
	go engine.updateLoop()
	if options.SyncPolicy == SyncInterval {
		ctx, cancel := context.WithCancel(context.Background())
		engine.cancel = cancel
		go engine.syncLoop(ctx)
	} else {
		close(engine.done)
	}
	return engine, nil
}

func (e *BoltEngine) updateLoop() {
	defer close(e.writerDone)
	for first := range e.updates {
		updates := []*boltUpdate{first}
		timer := time.NewTimer(e.batchWindow)
		collect := first.async
		if !collect {
			// A synchronous caller is a barrier. Merge work already queued,
			// without adding a batch timer to its critical path.
			for len(updates) < 256 {
				select {
				case update, ok := <-e.updates:
					if !ok {
						goto commit
					}
					updates = append(updates, update)
				default:
					goto commit
				}
			}
		}
		for collect && len(updates) < 256 {
			select {
			case update, ok := <-e.updates:
				if !ok {
					collect = false
					break
				}
				updates = append(updates, update)
				if !update.async {
					collect = false
				}
			case <-timer.C:
				collect = false
			}
		}
	commit:
		timer.Stop()
		e.commitUpdates(updates)
	}
}

func (e *BoltEngine) finishUpdate(update *boltUpdate, err error) {
	e.pending.Add(-1)
	if update.done != nil {
		update.done <- err
	}
}

func (e *BoltEngine) commitUpdates(updates []*boltUpdate) {
	if err := e.writeFailure(); err != nil {
		for _, update := range updates {
			e.finishUpdate(update, err)
		}
		return
	}
	pending := updates[:0]
	for _, update := range updates {
		if !update.async {
			if err := update.ctx.Err(); err != nil {
				e.finishUpdate(update, err)
				continue
			}
		}
		pending = append(pending, update)
	}
	for len(pending) > 0 {
		var failed *boltUpdate
		err := e.db.Update(func(tx *bolt.Tx) error {
			// A grouped update frequently contains many creates. Keep the
			// allocator high-water mark in transaction-local state so each
			// callback does not have to seek and clone the same state record.
			// boltTx.Put updates the state when a full Apply writes it directly.
			state := &boltTxState{}
			writerTx := boltTx{tx: tx, state: state}
			for _, update := range pending {
				if err := update.fn(writerTx); err != nil {
					failed = update
					return err
				}
			}
			return writerTx.flushNextInode()
		})
		if failed == nil {
			if err != nil {
				e.recordWriteError(err)
			} else {
				e.commitSeq.Add(1)
			}
			for _, update := range pending {
				e.finishUpdate(update, err)
			}
			return
		}
		if failed.async {
			e.recordWriteError(err)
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

func (e *BoltEngine) recordWriteError(err error) {
	if err == nil {
		return
	}
	e.writeMu.Lock()
	if e.writeErr == nil {
		e.writeErr = err
	}
	e.writeMu.Unlock()
}

func (e *BoltEngine) writeFailure() error {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	return e.writeErr
}

func (e *BoltEngine) syncLoop(ctx context.Context) {
	defer close(e.done)
	ticker := time.NewTicker(e.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = e.Sync(ctx)
		}
	}
}

// View executes a consistent read transaction. Values passed to ForEach are
// zero-copy and remain valid only for the duration of that iteration callback.
func (e *BoltEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.lifecycle.RLock()
	defer e.lifecycle.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	return e.db.View(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return fn(boltReadTx{tx: tx})
	})
}

// Snapshot writes a transactionally consistent copy of the live database. It
// first applies queued updates and fsyncs the database, then streams a read
// transaction to w so callers can upload it without copying a live mmap file.
func (e *BoltEngine) Snapshot(ctx context.Context, w io.Writer) error {
	if w == nil {
		return errors.New("metadata snapshot writer is nil")
	}
	if err := e.Sync(ctx); err != nil {
		return err
	}
	e.lifecycle.RLock()
	defer e.lifecycle.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	return e.db.View(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := tx.WriteTo(contextWriter{ctx: ctx, writer: w})
		return err
	})
}

type contextWriter struct {
	ctx    context.Context
	writer io.Writer
}

func (w contextWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.writer.Write(p)
}

// Update commits one atomic bbolt transaction. Independent callers are grouped
// into one writer transaction for a short window so concurrent FUSE creates do
// not each pay for a B+tree root update.
func (e *BoltEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.lifecycle.RLock()
	defer e.lifecycle.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	if err := e.writeFailure(); err != nil {
		return fmt.Errorf("metadata database is unhealthy after a write failure: %w", err)
	}
	update := &boltUpdate{ctx: ctx, fn: fn, done: make(chan error, 1)}
	e.pending.Add(1)
	select {
	case e.updates <- update:
	case <-ctx.Done():
		e.pending.Add(-1)
		return ctx.Err()
	}
	// Once queued, only the writer knows whether the callback committed or
	// rolled back. Returning request cancellation here could leave Namespace
	// on its old RAM image while a callback that ignored cancellation commits.
	return <-update.done
}

// UpdateAsync queues a mutation for the next grouped bbolt transaction. The
// namespace publishes its in-memory view after this call succeeds; Sync waits
// for every queued mutation and drives the database fsync barrier.
func (e *BoltEngine) UpdateAsync(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.lifecycle.RLock()
	defer e.lifecycle.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	if err := e.writeFailure(); err != nil {
		return fmt.Errorf("metadata database is unhealthy after a write failure: %w", err)
	}
	update := &boltUpdate{ctx: ctx, fn: fn, async: true}
	e.pending.Add(1)
	select {
	case e.updates <- update:
		return nil
	case <-ctx.Done():
		e.pending.Add(-1)
		return ctx.Err()
	}
}

func (e *BoltEngine) flush(ctx context.Context) error {
	update := &boltUpdate{ctx: ctx, fn: func(Tx) error { return nil }, done: make(chan error, 1)}
	e.pending.Add(1)
	select {
	case e.updates <- update:
	case <-ctx.Done():
		e.pending.Add(-1)
		return ctx.Err()
	}
	select {
	case err := <-update.done:
		if err != nil {
			return err
		}
		return e.writeFailure()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Barrier makes accepted updates visible to database readers without fsync.
// It is cheap on an idle engine; callers must exclude namespace mutations if
// they need the persistent dentry index and the RAM namespace at one boundary.
func (e *BoltEngine) Barrier(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.lifecycle.RLock()
	defer e.lifecycle.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	if err := e.writeFailure(); err != nil {
		return err
	}
	if e.pending.Load() == 0 {
		return nil
	}
	return e.flush(ctx)
}

func (e *BoltEngine) Sync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.lifecycle.RLock()
	defer e.lifecycle.RUnlock()
	if e.closed {
		return errors.New("metadata database is closed")
	}
	if err := e.writeFailure(); err != nil {
		return err
	}
	// An idle queue needs a file sync boundary, not an empty B+tree commit.
	// Every accepted update increments pending before enqueueing; concurrent
	// arrivals after this check belong to a later synchronization boundary.
	if e.pending.Load() != 0 {
		if err := e.flush(ctx); err != nil {
			return fmt.Errorf("flush metadata writes: %w", err)
		}
	}
	e.syncMu.Lock()
	defer e.syncMu.Unlock()
	// Pages are written by the commit itself; only the durability barrier was
	// deferred by NoSync. If nothing committed since the last successful file
	// sync, this boundary is already durable and another fdatasync would be
	// redundant. A commit racing with the sync above/below either lands in this
	// file sync or advances commitSeq past the stored sequence, so the next
	// caller still syncs it.
	commits := e.commitSeq.Load()
	if commits == e.syncedSeq.Load() {
		return nil
	}
	if err := e.fileSync(); err != nil {
		return fmt.Errorf("sync metadata database: %w", err)
	}
	e.syncedSeq.Store(commits)
	return nil
}

// CommitCount reports the number of successful bbolt transactions committed
// since OpenBolt. It is a read-only diagnostic counter and does not change
// grouping, durability or the Sync boundary.
func (e *BoltEngine) CommitCount() uint64 {
	if e == nil {
		return 0
	}
	return e.commitSeq.Load()
}

func (e *BoltEngine) Close() error {
	if e.cancel != nil {
		e.cancel()
	}
	<-e.done
	e.lifecycle.Lock()
	defer e.lifecycle.Unlock()
	if e.closed {
		return nil
	}
	close(e.updates)
	<-e.writerDone
	writeErr := e.writeFailure()
	e.syncMu.Lock()
	syncErr := e.db.Sync()
	e.syncMu.Unlock()
	closeErr := e.db.Close()
	e.closed = true
	if syncErr != nil {
		return fmt.Errorf("sync metadata database: %w", syncErr)
	}
	if writeErr != nil {
		return fmt.Errorf("metadata database write failed before close: %w", writeErr)
	}
	return closeErr
}

type boltReadTx struct{ tx *bolt.Tx }

func (tx boltReadTx) Get(bucket, key []byte) ([]byte, error) {
	value := tx.tx.Bucket(bucket)
	if value == nil {
		return nil, ErrNotFound
	}
	data := value.Get(key)
	if data == nil {
		return nil, ErrNotFound
	}
	return bytes.Clone(data), nil
}

func (tx boltReadTx) ForEach(bucket, prefix []byte, fn func(key, value []byte) error) error {
	bucketValue := tx.tx.Bucket(bucket)
	if bucketValue == nil {
		return nil
	}
	cursor := bucketValue.Cursor()
	for key, value := cursor.Seek(prefix); key != nil && bytes.HasPrefix(key, prefix); key, value = cursor.Next() {
		if err := fn(key, value); err != nil {
			return err
		}
	}
	return nil
}

func (tx boltReadTx) Range(bucket, prefix, after []byte, fn func([]byte, []byte) (bool, error)) error {
	b := tx.tx.Bucket(bucket)
	if b == nil {
		return nil
	}
	start := prefix
	if bytes.Compare(after, start) > 0 {
		start = after
	}
	cursor := b.Cursor()
	key, value := cursor.Seek(start)
	if len(after) > 0 && bytes.Equal(key, after) {
		key, value = cursor.Next()
	}
	for ; key != nil && bytes.HasPrefix(key, prefix); key, value = cursor.Next() {
		more, err := fn(key, value)
		if err != nil {
			return err
		}
		if !more {
			return nil
		}
	}
	return nil
}

type boltTxState struct {
	nextInode uint64
	loaded    bool
	exists    bool
	raw       []byte
	dirty     bool
}

type boltTx struct {
	tx    *bolt.Tx
	state *boltTxState
}

func (tx boltTx) Get(bucket, key []byte) ([]byte, error) {
	if tx.state != nil && bytes.Equal(bucket, []byte(stateBucket)) && bytes.Equal(key, []byte(stateNextIno)) {
		return tx.getNextInode()
	}
	return (boltReadTx{tx: tx.tx}).Get(bucket, key)
}

func (tx boltTx) ForEach(bucket, prefix []byte, fn func(key, value []byte) error) error {
	return (boltReadTx{tx: tx.tx}).ForEach(bucket, prefix, fn)
}

func (tx boltTx) Put(bucket, key, value []byte) error {
	if len(key) == 0 {
		return errors.New("metadata key is empty")
	}
	bucketValue, err := tx.tx.CreateBucketIfNotExists(bucket)
	if err != nil {
		return err
	}
	if err := bucketValue.Put(key, value); err != nil {
		return err
	}
	if tx.state != nil && bytes.Equal(bucket, []byte(stateBucket)) && bytes.Equal(key, []byte(stateNextIno)) {
		tx.state.raw = nil
		if len(value) == 8 {
			tx.state.nextInode = binary.BigEndian.Uint64(value)
			tx.state.loaded = true
			tx.state.exists = true
			tx.state.dirty = false
		} else {
			// Match putNextInode's handling of malformed existing values:
			// the next advance replaces them with a valid eight-byte value.
			tx.state.nextInode = 0
			tx.state.loaded = true
			tx.state.exists = true
			tx.state.raw = bytes.Clone(value)
			tx.state.dirty = false
		}
	}
	return nil
}

func (tx boltTx) Delete(bucket, key []byte) error {
	bucketValue := tx.tx.Bucket(bucket)
	if bucketValue == nil {
		return nil
	}
	if err := bucketValue.Delete(key); err != nil {
		return err
	}
	if tx.state != nil && bytes.Equal(bucket, []byte(stateBucket)) && bytes.Equal(key, []byte(stateNextIno)) {
		tx.state.nextInode = 0
		tx.state.loaded = true
		tx.state.exists = false
		tx.state.raw = nil
		tx.state.dirty = false
	}
	return nil
}

var _ Engine = (*BoltEngine)(nil)
var _ Syncer = (*BoltEngine)(nil)

// advanceNextInode is a bolt-only fast path for the allocator record. The
// generic Tx API retains its old Get/Put behavior for other engines. One
// read is needed per grouped bbolt transaction, then each create only updates
// the in-memory high-water mark when it actually advances it.
func (tx boltTx) advanceNextInode(next uint64) error {
	if tx.state == nil {
		return errors.New("bbolt transaction allocator state is nil")
	}
	if !tx.state.loaded {
		if _, err := tx.getNextInode(); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	if tx.state.nextInode >= next {
		return nil
	}
	tx.state.nextInode = next
	tx.state.exists = true
	tx.state.raw = nil
	tx.state.dirty = true
	return nil
}

func (tx boltTx) getNextInode() ([]byte, error) {
	if tx.state.loaded {
		if !tx.state.exists {
			return nil, ErrNotFound
		}
		if tx.state.raw != nil {
			return bytes.Clone(tx.state.raw), nil
		}
		value := make([]byte, 8)
		binary.BigEndian.PutUint64(value, tx.state.nextInode)
		return value, nil
	}
	bucket := tx.tx.Bucket([]byte(stateBucket))
	if bucket == nil {
		tx.state.loaded = true
		tx.state.exists = false
		return nil, ErrNotFound
	}
	current := bucket.Get([]byte(stateNextIno))
	if current == nil {
		tx.state.loaded = true
		tx.state.exists = false
		return nil, ErrNotFound
	}
	tx.state.loaded = true
	tx.state.exists = true
	if len(current) == 8 {
		tx.state.nextInode = binary.BigEndian.Uint64(current)
	} else {
		tx.state.raw = bytes.Clone(current)
	}
	return bytes.Clone(current), nil
}

func (tx boltTx) flushNextInode() error {
	if tx.state == nil || !tx.state.dirty {
		return nil
	}
	bucket, err := tx.tx.CreateBucketIfNotExists([]byte(stateBucket))
	if err != nil {
		return err
	}
	var value [8]byte
	binary.BigEndian.PutUint64(value[:], tx.state.nextInode)
	if err := bucket.Put([]byte(stateNextIno), value[:]); err != nil {
		return err
	}
	tx.state.dirty = false
	return nil
}
