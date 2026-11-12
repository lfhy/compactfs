package meta

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lfhy/compactfs/utils"
)

// NativeOptions selects the durability boundary of the native sequential WAL.
// SyncInterval defaults to 50ms; ordinary Update does not promise an fsync.
type NativeOptions struct {
	SyncPolicy   SyncPolicy
	SyncInterval time.Duration
}
type nativeFile interface {
	Write([]byte) (int, error)
	Sync() error
	Close() error
}

// NativeEngine stores binary bucket records in a checksummed WAL and an
// immutable ordered RAM tree. Namespace still has its own RAM inode indexes.
// A writer is serialized across append/fsync/compaction, but readers capture
// one tree root under a short lock and never hold a RAM lock across file I/O.
// It deliberately does not implement AsyncUpdater.
type NativeEngine struct {
	writer    sync.Mutex
	mu        sync.RWMutex
	root      *nativeNode
	failure   error
	closed    bool
	file      nativeFile
	directory string
	seq       uint64
	policy    SyncPolicy
	release   func()
	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
	// Filesystem operations are instance-owned so deterministic tests can
	// inject a failure at the publish boundary without global hook races.
	syncDirectory func(string) error
	rename        func(string, string) error
}

func OpenNative(directory string, options NativeOptions) (*NativeEngine, error) {
	if directory == "" || options.SyncPolicy > SyncNever || options.SyncInterval < 0 {
		return nil, errors.New("invalid native metadata options")
	}
	directory = filepath.Clean(directory)
	if options.SyncPolicy == 0 {
		options.SyncPolicy = SyncInterval
	}
	if options.SyncInterval == 0 {
		options.SyncInterval = 50 * time.Millisecond
	}
	entries, err := os.ReadDir(directory)
	if err == nil && len(entries) > 0 {
		found, err := isNativeDirectory(directory)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, errors.New("nonempty metadata directory is not a native database")
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := utils.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	release, err := utils.LockState(filepath.Join(directory, "owner"))
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			release()
		}
	}()
	path := filepath.Join(directory, nativeFileName)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0600)
	if errors.Is(err, os.ErrNotExist) {
		// Recheck after taking ownership: do not initialize foreign content
		// which appeared while this process waited for the lock.
		entries, err = os.ReadDir(directory)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if entry.Name() != "owner.lock" {
				return nil, errors.New("native metadata directory changed during open")
			}
		}
		file, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR|os.O_APPEND, 0600)
		if err != nil {
			return nil, err
		}
		if err = nativeWriteFull(file, nativeHeader(nativeHeaderSize, 0)); err == nil {
			err = file.Sync()
		}
		if err == nil {
			err = utils.SyncDir(directory)
		}
		if err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	if err != nil {
		return nil, err
	}
	root, seq, err := nativeReplay(file)
	if err == nil {
		err = file.Sync()
	}
	if err == nil {
		err = utils.SyncDir(directory)
	}
	if err == nil {
		err = utils.SyncDir(filepath.Dir(directory))
	}
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	e := &NativeEngine{root: root, file: file, directory: directory, seq: seq, policy: options.SyncPolicy, release: release, done: make(chan struct{}), syncDirectory: utils.SyncDir, rename: os.Rename}
	ctx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel
	if options.SyncPolicy == SyncInterval {
		go e.syncLoop(ctx, options.SyncInterval)
	} else {
		close(e.done)
	}
	success = true
	return e, nil
}

func (*NativeEngine) Name() string { return EngineNative }
func (e *NativeEngine) state() (*nativeNode, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, errors.New("native metadata database is closed")
	}
	if e.failure != nil {
		return nil, e.failure
	}
	return e.root, nil
}
func (e *NativeEngine) poison(err error) error {
	if err == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.failure == nil {
		e.failure = fmt.Errorf("native metadata database is unhealthy: %w", err)
	}
	return e.failure
}
func (e *NativeEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if fn == nil {
		return errors.New("nil native metadata view")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := e.state()
	if err != nil {
		return err
	}
	return fn(nativeReadTx{root: root, ctx: ctx})
}
func (e *NativeEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if fn == nil {
		return errors.New("nil native metadata transaction")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.writer.Lock()
	defer e.writer.Unlock()
	root, err := e.state()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx := &nativeWriteTx{nativeReadTx: nativeReadTx{root: root, ctx: ctx}, bytes: 4}
	if err := fn(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(tx.ops) == 0 {
		return nil
	}
	if e.seq == ^uint64(0) {
		return errors.New("native metadata transaction sequence exhausted")
	}
	frame, err := nativeEncodeFrame(e.seq+1, tx.ops)
	if err != nil {
		return err
	}
	// This is the acceptance point: cancellation during append cannot undo an
	// uncertain disk write or turn an accepted mutation into a request retry.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := nativeWriteFull(e.file, frame); err != nil {
		return e.poison(fmt.Errorf("append transaction: %w", err))
	}
	if e.policy == SyncAlways {
		if err := e.file.Sync(); err != nil {
			return e.poison(fmt.Errorf("sync transaction: %w", err))
		}
	}
	e.seq++
	e.mu.Lock()
	e.root = tx.root
	e.mu.Unlock()
	return nil
}
func (e *NativeEngine) syncLoop(ctx context.Context, interval time.Duration) {
	defer close(e.done)
	ticker := time.NewTicker(interval)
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
func (e *NativeEngine) Sync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.writer.Lock()
	defer e.writer.Unlock()
	if _, err := e.state(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.file.Sync(); err != nil {
		return e.poison(fmt.Errorf("sync WAL: %w", err))
	}
	return nil
}
func (e *NativeEngine) Barrier(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Every accepted Update has published synchronously. No empty transaction
	// or file sync is needed just to read the ordered dentry index.
	_, err := e.state()
	return err
}
func (e *NativeEngine) Snapshot(ctx context.Context, w io.Writer) error {
	if err := e.Sync(ctx); err != nil {
		return err
	}
	return snapshotImage(ctx, e, w)
}

// Compact blocks other writers while it streams a new checkpoint. Existing
// and new readers continue using immutable RAM roots. There is no auto-compact:
// the long writer pause is an explicit maintenance decision.
func (e *NativeEngine) Compact(ctx context.Context) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.writer.Lock()
	defer e.writer.Unlock()
	root, err := e.state()
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(e.directory, ".native-checkpoint-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	defer func() { result = errors.Join(result, tmp.Close()) }()
	if err := nativeWriteFull(tmp, nativeHeader(nativeHeaderSize, 0)); err != nil {
		return err
	}
	var seq uint64
	offset := uint64(nativeHeaderSize)
	var ops []nativeMutation
	size := 4
	flush := func() error {
		if len(ops) == 0 {
			return nil
		}
		frame, err := nativeEncodeFrame(seq+1, ops)
		if err != nil {
			return err
		}
		if err := nativeWriteFull(tmp, frame); err != nil {
			return err
		}
		seq++
		offset += uint64(len(frame))
		clear(ops)
		ops = ops[:0]
		size = 4
		return nil
	}
	it := nativeSeek(root, "")
	for n := it.next(); n != nil; n = it.next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		need := 13 + len(n.key) + len(n.value)
		if len(ops) > 0 && (len(ops) >= 256 || size+need > 8<<20) {
			if err := flush(); err != nil {
				return err
			}
		}
		ops = append(ops, nativeMutation{key: n.key, value: n.value})
		size += need
	}
	if err := flush(); err != nil {
		return err
	}
	if _, err := tmp.WriteAt(nativeHeader(offset, seq), 0); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return e.poison(fmt.Errorf("sync checkpoint: %w", err))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// A separately opened append descriptor avoids O_APPEND on the WriteAt
	// header rewrite and transfers ownership only after directory durability.
	replacement, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	if err := e.rename(tmpPath, filepath.Join(e.directory, nativeFileName)); err != nil {
		_ = replacement.Close()
		return e.poison(fmt.Errorf("publish checkpoint: %w", err))
	}
	if err := e.syncDirectory(e.directory); err != nil {
		_ = replacement.Close()
		return e.poison(fmt.Errorf("sync checkpoint directory: %w", err))
	}
	previous := e.file
	e.file = replacement
	e.seq = seq
	if err := previous.Close(); err != nil {
		return e.poison(fmt.Errorf("close previous WAL: %w", err))
	}
	return nil
}
func (e *NativeEngine) CompactAsync(ctx context.Context) <-chan error {
	result := make(chan error, 1)
	go func() { result <- e.Compact(ctx); close(result) }()
	return result
}
func (e *NativeEngine) Close() error {
	e.closeOnce.Do(func() {
		e.cancel()
		<-e.done
		e.writer.Lock()
		defer e.writer.Unlock()
		e.mu.Lock()
		e.closed = true
		failure := e.failure
		e.mu.Unlock()
		// Release the descriptor and stable ownership lock even after fsync
		// failure. Retrying Close cannot resurrect a poisoned engine.
		e.closeErr = errors.Join(failure, e.file.Sync(), e.file.Close())
		e.release()
	})
	return e.closeErr
}

var _ Engine = (*NativeEngine)(nil)
var _ Syncer = (*NativeEngine)(nil)
var _ Barrier = (*NativeEngine)(nil)
var _ Snapshotter = (*NativeEngine)(nil)
var _ Compactor = (*NativeEngine)(nil)
