package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	pdb "github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/lfhy/compactfs/utils"
)

type PebbleOptions struct {
	CacheBytes   int64
	SyncPolicy   SyncPolicy
	SyncInterval time.Duration
}

// PebbleEngine implements the same bucket transaction contract as BoltEngine.
// Namespace still owns its current RAM index. This engine is separate from the
// standalone low-memory inode/dentry research Store in meta/pebble.
type PebbleEngine struct {
	lifecycle sync.RWMutex
	writer    sync.Mutex
	db        *pdb.DB
	policy    SyncPolicy
	writeErr  error
	closed    bool
	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

var pebbleHeader = []byte("compactfs.bucket-engine.v1")

func OpenPebble(directory string, options PebbleOptions) (*PebbleEngine, error) {
	if directory == "" || options.CacheBytes < 0 || options.SyncInterval < 0 || options.SyncPolicy > SyncNever {
		return nil, errors.New("invalid Pebble metadata options")
	}
	directory = filepath.Clean(directory)
	if options.CacheBytes == 0 {
		options.CacheBytes = 128 << 20
	}
	if options.SyncPolicy == 0 {
		options.SyncPolicy = SyncInterval
	}
	if options.SyncInterval == 0 {
		options.SyncInterval = 50 * time.Millisecond
	}
	if entries, err := os.ReadDir(directory); err == nil && len(entries) > 0 {
		// Do not initialize an unrelated directory before checking its format.
		description, err := pdb.Peek(directory, vfs.Default)
		if err != nil {
			return nil, err
		}
		if !description.Exists {
			return nil, errors.New("nonempty metadata directory is not a Pebble database")
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := utils.MkdirAll(filepath.Dir(directory), 0700); err != nil {
		return nil, err
	}
	var levels [7]pdb.LevelOptions
	for i := range levels {
		levels[i].FilterPolicy = bloom.FilterPolicy(10)
	}
	db, err := pdb.Open(directory, &pdb.Options{CacheSize: options.CacheBytes, MemTableSize: 16 << 20,
		MemTableStopWritesThreshold: 2, MaxOpenFiles: 256, Levels: levels})
	if err != nil {
		return nil, err
	}
	// A tag outside the bucket keyspace rejects foreign databases (including
	// the earlier standalone prototype) instead of silently initializing them.
	err = func() error {
		v, closer, err := db.Get([]byte{0})
		if err == nil {
			valid := bytes.Equal(v, pebbleHeader)
			closeErr := closer.Close()
			if !valid {
				return errors.New("unknown Pebble metadata format")
			}
			return closeErr
		}
		if !errors.Is(err, pdb.ErrNotFound) {
			return err
		}
		it, err := db.NewIter(nil)
		if err != nil {
			return err
		}
		nonempty := it.First()
		err = errors.Join(it.Error(), it.Close())
		if err != nil {
			return err
		}
		if nonempty {
			return errors.New("foreign Pebble database; refusing to initialize")
		}
		return db.Set([]byte{0}, pebbleHeader, pdb.Sync)
	}()
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if err := utils.SyncDir(filepath.Dir(directory)); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	e := &PebbleEngine{db: db, policy: options.SyncPolicy, done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel
	go func() {
		defer close(e.done)
		ticker := time.NewTicker(options.SyncInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if e.policy == SyncInterval {
					_ = e.Sync(ctx)
				}
			}
		}
	}()
	return e, nil
}

func (*PebbleEngine) Name() string { return EnginePebble }

func (e *PebbleEngine) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.lifecycle.RLock()
	if e.closed {
		e.lifecycle.RUnlock()
		return errors.New("metadata database is closed")
	}
	return nil
}

func (e *PebbleEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.lifecycle.RUnlock()
	view := e.db.NewSnapshot()
	defer view.Close()
	return fn(pebbleReadTx{reader: view, ctx: ctx})
}

func (e *PebbleEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.lifecycle.RUnlock()
	e.writer.Lock()
	defer e.writer.Unlock()
	if e.writeErr != nil {
		return e.writeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b := e.db.NewIndexedBatch()
	defer b.Close()
	if err := fn(pebbleTx{pebbleReadTx: pebbleReadTx{reader: b, ctx: ctx}, batch: b}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	writes := pdb.NoSync
	if e.policy == SyncAlways {
		writes = pdb.Sync
	}
	e.writeErr = b.Commit(writes)
	return e.writeErr
}

func (e *PebbleEngine) Sync(ctx context.Context) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.lifecycle.RUnlock()
	e.writer.Lock()
	defer e.writer.Unlock()
	if e.writeErr != nil {
		return e.writeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.writeErr = e.db.LogData(nil, pdb.Sync)
	return e.writeErr
}

// Barrier needs no queue flush: every accepted Update is already committed.
func (e *PebbleEngine) Barrier(ctx context.Context) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.lifecycle.RUnlock()
	e.writer.Lock()
	defer e.writer.Unlock()
	return e.writeErr
}

// Snapshot uses the common binary interchange image, independent of the active
// engine. Existing backup normalization and staged-reference pinning apply.
func (e *PebbleEngine) Snapshot(ctx context.Context, w io.Writer) error {
	if err := e.Sync(ctx); err != nil {
		return err
	}
	return snapshotImage(ctx, e, w)
}

func (e *PebbleEngine) Compact(ctx context.Context) error {
	if err := e.acquire(ctx); err != nil {
		return err
	}
	defer e.lifecycle.RUnlock()
	if err := e.db.Flush(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.db.Compact(ctx, []byte{1}, []byte{2}, true)
}

func (e *PebbleEngine) Close() error {
	e.closeOnce.Do(func() {
		e.cancel()
		<-e.done
		e.lifecycle.Lock()
		defer e.lifecycle.Unlock()
		e.closed = true
		e.closeErr = errors.Join(e.writeErr, e.db.LogData(nil, pdb.Sync), e.db.Close())
	})
	return e.closeErr
}

type pebbleReader interface {
	Get([]byte) ([]byte, io.Closer, error)
	NewIter(*pdb.IterOptions) (*pdb.Iterator, error)
}

type pebbleReadTx struct {
	reader pebbleReader
	ctx    context.Context
}

func bucketPrefix(bucket []byte) ([]byte, error) {
	if len(bucket) == 0 || len(bucket) > 65535 {
		return nil, errors.New("metadata bucket name must be 1..65535 bytes")
	}
	return append(binary.BigEndian.AppendUint16([]byte{1}, uint16(len(bucket))), bucket...), nil
}

func (tx pebbleReadTx) Get(bucket, key []byte) ([]byte, error) {
	if err := tx.ctx.Err(); err != nil {
		return nil, err
	}
	prefix, err := bucketPrefix(bucket)
	if err != nil {
		return nil, err
	}
	data, closer, err := tx.reader.Get(append(prefix, key...))
	if errors.Is(err, pdb.ErrNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	return bytes.Clone(data), nil
}

func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		end[i]++
		if end[i] != 0 {
			return end[:i+1]
		}
	}
	return nil
}

func (tx pebbleReadTx) Range(bucket, prefix, after []byte, visit func([]byte, []byte) (bool, error)) error {
	base, err := bucketPrefix(bucket)
	if err != nil {
		return err
	}
	lower := append(bytes.Clone(base), prefix...)
	it, err := tx.reader.NewIter(&pdb.IterOptions{LowerBound: lower, UpperBound: prefixEnd(lower)})
	if err != nil {
		return err
	}
	defer it.Close()
	start := lower
	if bytes.Compare(after, prefix) >= 0 {
		start = append(bytes.Clone(base), after...)
	}
	valid := it.SeekGE(start)
	if valid && len(after) > 0 && bytes.Equal(it.Key()[len(base):], after) {
		valid = it.Next()
	}
	for ; valid; valid = it.Next() {
		if err := tx.ctx.Err(); err != nil {
			return err
		}
		more, err := visit(it.Key()[len(base):], it.Value())
		if err != nil {
			return err
		}
		if !more {
			break
		}
	}
	return it.Error()
}

func (tx pebbleReadTx) ForEach(bucket, prefix []byte, visit func([]byte, []byte) error) error {
	return tx.Range(bucket, prefix, nil, func(k, v []byte) (bool, error) { return true, visit(k, v) })
}

func (tx pebbleReadTx) Buckets(visit func([]byte) error) error {
	it, err := tx.reader.NewIter(&pdb.IterOptions{LowerBound: []byte{1}, UpperBound: []byte{2}})
	if err != nil {
		return err
	}
	defer it.Close()
	for valid := it.First(); valid; {
		if err := tx.ctx.Err(); err != nil {
			return err
		}
		key := it.Key()
		if len(key) < 4 {
			return errors.New("invalid metadata bucket key")
		}
		size := int(binary.BigEndian.Uint16(key[1:3]))
		if size == 0 || 3+size >= len(key) {
			return errors.New("invalid metadata bucket key")
		}
		base := bytes.Clone(key[:3+size])
		if err := visit(base[3:]); err != nil {
			return err
		}
		valid = it.SeekGE(prefixEnd(base))
	}
	return it.Error()
}

type pebbleTx struct {
	pebbleReadTx
	batch *pdb.Batch
}

func (tx pebbleTx) Put(bucket, key, value []byte) error {
	if len(key) == 0 {
		return errors.New("metadata key is empty")
	}
	prefix, err := bucketPrefix(bucket)
	if err != nil {
		return err
	}
	return tx.batch.Set(append(prefix, key...), value, nil)
}

func (tx pebbleTx) Delete(bucket, key []byte) error {
	prefix, err := bucketPrefix(bucket)
	if err != nil {
		return err
	}
	return tx.batch.Delete(append(prefix, key...), nil)
}

var _ Engine = (*PebbleEngine)(nil)
var _ Syncer = (*PebbleEngine)(nil)
var _ Snapshotter = (*PebbleEngine)(nil)
var _ RangeReadTx = pebbleReadTx{}
var _ BucketReadTx = pebbleReadTx{}
