package replica

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
)

var (
	ErrReplicaStoreUnavailable = errors.New("replica store unavailable; close and reopen to recover")
	ErrReplicaSnapshotStale    = errors.New("snapshot precedes applied replica mutations")
)

type ReplicaStoreConfig struct {
	Options meta.Options
	Home    meta.HomeConfig
	Limits  meta.MutationSnapshotLimits
}

// ReplicaInstallResult describes the active database, not the private candidate.
// Published also holds for an already installed receipt. Durable means its
// directory publication is confirmed; Ready means the owned engine is usable.
// Errors after publication never authorize removing or replacing that database.
type ReplicaInstallResult struct {
	Info         meta.MutationSnapshotInfo
	Position     meta.MutationPosition
	Published    bool
	Durable      bool
	Ready        bool
	PreviousPath string
}

type replicaStoreOperations struct {
	open     func(meta.Options) (meta.Engine, error)
	exchange func(string, string) error
	syncDir  func(string) error
}

// ReplicaStore owns a replaceable local replication-only engine. All entry
// points serialize with installation and Close; it exposes no borrowed base or
// AsyncUpdater. It must not underlie a live Namespace RAM view. Callbacks must
// not reenter the store. The caller holds Options.Path+".lock" throughout Open,
// every request, Close, and recovery; the store never replaces that outer lock.
type ReplicaStore struct {
	mu       sync.Mutex
	config   ReplicaStoreConfig
	ops      replicaStoreOperations
	base     meta.Engine
	failure  error
	closed   bool
	closeErr error
	life     context.Context
	cancel   context.CancelFunc
}

// OpenReplicaStore recovers an interrupted installation before normal Open can
// initialize a missing database. It starts no network or background delivery.
// Native and bbolt are supported; auto retains meta.Open's normal selection.
func OpenReplicaStore(ctx context.Context, config ReplicaStoreConfig) (*ReplicaStore, error) {
	return openReplicaStore(ctx, config, replicaStoreOperations{open: meta.Open, exchange: exchangeReplicaStore, syncDir: utils.SyncDir})
}

func openReplicaStore(ctx context.Context, config ReplicaStoreConfig, ops replicaStoreOperations) (*ReplicaStore, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validEventualHome(config.Home) || strings.TrimSpace(config.Options.Path) == "" {
		return nil, ErrEventualIdentity
	}
	path, err := filepath.Abs(config.Options.Path)
	if err != nil {
		return nil, err
	}
	config.Options.Path = filepath.Clean(path)
	kind, err := meta.NormalizeEngine(config.Options.Engine)
	if err != nil {
		return nil, err
	}
	config.Options.Engine = kind
	life, cancel := context.WithCancel(context.Background())
	e := &ReplicaStore{config: config, ops: ops, life: life, cancel: cancel}
	if err := e.recover(ctx); err != nil {
		cancel()
		return nil, err
	}
	kind, err = e.config.Options.Kind()
	if err != nil {
		cancel()
		return nil, err
	}
	if kind != meta.EngineNative && kind != meta.EngineBolt {
		cancel()
		return nil, fmt.Errorf("replica store supports native and bbolt, got %s", kind)
	}
	e.config.Options.Engine = kind
	base, err := ops.open(e.config.Options)
	if err == nil {
		err = meta.InitMutationReplica(ctx, base, config.Home)
	}
	if err != nil {
		cancel()
		if base != nil {
			err = errors.Join(err, base.Close())
		}
		return nil, err
	}
	e.base = base
	return e, nil
}

func (e *ReplicaStore) operation(ctx context.Context) (context.Context, func()) {
	op, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(e.life, cancel)
	return op, func() { stop(); cancel() }
}

func (e *ReplicaStore) available(ctx context.Context) error {
	if e.closed || e.life.Err() != nil || e.base == nil {
		return errors.Join(ErrReplicaStoreUnavailable, e.failure)
	}
	if e.failure != nil {
		return errors.Join(ErrReplicaStoreUnavailable, e.failure)
	}
	return ctx.Err()
}

func (e *ReplicaStore) View(ctx context.Context, fn func(meta.ReadTx) error) error {
	op, cancel := e.operation(ctx)
	defer cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(op); err != nil {
		return err
	}
	return e.base.View(op, fn)
}

func (e *ReplicaStore) Update(ctx context.Context, fn func(meta.Tx) error) error {
	op, cancel := e.operation(ctx)
	defer cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(op); err != nil {
		return err
	}
	return e.base.Update(op, fn)
}

func (e *ReplicaStore) Sync(ctx context.Context) error {
	op, cancel := e.operation(ctx)
	defer cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(op); err != nil {
		return err
	}
	return e.sync(op)
}

func (e *ReplicaStore) sync(ctx context.Context) error {
	if err := e.base.(meta.Syncer).Sync(ctx); err != nil {
		// A context rejected before admission is not a storage failure.
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			e.failure = err
		}
		return errors.Join(ErrReplicaStoreUnavailable, err)
	}
	return nil
}

func (e *ReplicaStore) Barrier(ctx context.Context) error {
	op, cancel := e.operation(ctx)
	defer cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(op); err != nil {
		return err
	}
	if barrier, ok := e.base.(meta.Barrier); ok {
		return barrier.Barrier(op)
	}
	return e.base.View(op, func(meta.ReadTx) error { return nil })
}

// Install accepts one authenticated, pinned snapshot. The receiver must also
// hold its unified Apply/status/install gate: ApplyMutationEvent spans Update
// and Sync and must not be split by an installation. Reader is borrowed; its
// transport owner must interrupt blocked Read calls during cancellation/stop.
// Exact receipt retries do not read r or discard any subsequently applied tail.
func (e *ReplicaStore) Install(ctx context.Context, r io.Reader, info meta.MutationSnapshotInfo) (result ReplicaInstallResult, err error) {
	op, cancel := e.operation(ctx)
	defer cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	result.Ready = !e.closed && e.life.Err() == nil && e.base != nil && e.failure == nil
	if err := e.available(op); err != nil {
		return result, err
	}
	if err := info.Validate(); err != nil {
		return result, err
	}
	if (EventualHome{info.Domain, info.HomeIncarnation, info.HomeEpoch}) != eventualHome(e.config.Home) {
		return result, meta.ErrHomeEpoch
	}
	if err := e.sync(op); err != nil {
		result.Ready = e.failure == nil
		return result, err
	}
	position, receipt, err := e.state(op, e.base)
	if err != nil {
		return result, err
	}
	result.Position = position
	if receipt != nil && *receipt == info {
		result.Info, result.Published, result.Durable = info, true, true
		return result, nil
	}
	if position.Sequence > info.Sequence {
		return result, ErrReplicaSnapshotStale
	}
	if receipt != nil && receipt.Sequence == info.Sequence {
		return result, meta.ErrMutationEventConflict
	}
	if r == nil {
		return result, meta.ErrMutationSnapshot
	}
	parent := filepath.Dir(e.config.Options.Path)
	job, err := os.MkdirTemp(parent, e.jobPrefix())
	if err != nil {
		return result, err
	}
	intent := replicaInstallIntent{Version: 1, Home: eventualHome(e.config.Home), Kind: e.config.Options.Engine, Info: info, Job: filepath.Base(job), Before: position, BeforeReceipt: receipt}
	if err := e.writeIntent(intent); err != nil {
		if _, existsErr := os.Lstat(e.intentPath()); !errors.Is(existsErr, os.ErrNotExist) {
			e.failure, result.Ready = err, false
			return result, err
		}
		return result, errors.Join(err, os.RemoveAll(job))
	}
	candidate := filepath.Join(job, "database")
	options := e.config.Options
	options.Path = candidate
	prepared, prepareErr := meta.InstallMutationSnapshot(op, r, e.config.Home, options, e.config.Limits)
	if prepareErr == nil && (!prepared.Published || !prepared.Durable || prepared.Info != info) {
		prepareErr = meta.ErrMutationSnapshot
	}
	if prepareErr == nil {
		prepareErr = op.Err()
	}
	if prepareErr != nil {
		if cleanupErr := e.abort(intent); cleanupErr != nil {
			e.failure, result.Ready = cleanupErr, false
			return result, errors.Join(prepareErr, cleanupErr)
		}
		return result, prepareErr
	}
	// Close is irreversible even when it returns a Sync error. Never retain an
	// old engine pointer as a fallback after this point.
	old := e.base
	e.base = nil
	if err = old.Close(); err != nil {
		e.failure, result.Ready = err, false
		return result, err
	}
	if err = e.ops.exchange(candidate, e.config.Options.Path); err != nil {
		e.failure, result.Ready = err, false
		return result, err
	}
	result.Info, result.Published, result.Ready, result.PreviousPath = info, true, false, candidate
	result.Position = meta.MutationPosition{HomeIncarnation: info.HomeIncarnation, HomeEpoch: info.HomeEpoch, Sequence: info.Sequence}
	// Once exchanged, finish recovery independent of the request deadline. A
	// lost reply must never cause rollback or destruction of the retained DB.
	commit := context.WithoutCancel(op)
	if err = e.syncPublication(job); err != nil {
		e.failure = err
		return result, err
	}
	result.Durable = true
	base, openErr := e.openExisting(e.config.Options.Path, e.config.Options.Engine)
	if openErr != nil {
		e.failure = openErr
		return result, openErr
	}
	e.base = base
	if err = e.sync(commit); err == nil {
		var installed *meta.MutationSnapshotInfo
		result.Position, installed, err = e.state(commit, base)
		if err == nil && (installed == nil || *installed != info) {
			err = meta.ErrMutationSnapshot
		}
	}
	if err == nil {
		err = e.clearIntent()
	}
	if err != nil {
		e.failure = err
		return result, err
	}
	result.Ready = true
	return result, nil
}

func (e *ReplicaStore) state(ctx context.Context, base meta.Engine) (meta.MutationPosition, *meta.MutationSnapshotInfo, error) {
	position, err := meta.ReadMutationPosition(ctx, base, e.config.Home.Domain)
	if err != nil {
		return position, nil, err
	}
	if position.HomeIncarnation != e.config.Home.HomeIncarnation || position.HomeEpoch != e.config.Home.HomeEpoch {
		return position, nil, meta.ErrHomeEpoch
	}
	receipt, found, err := meta.ReadMutationSnapshotReceipt(ctx, base, e.config.Home.Domain)
	if err != nil || !found {
		return position, nil, err
	}
	return position, &receipt, nil
}

// Close first seals admission and cancels active operations, then joins them
// before closing the current owned engine once. Stop/join transports first so
// borrowed stream readers cannot remain blocked inside Read.
func (e *ReplicaStore) Close() error {
	e.cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.closed {
		e.closed = true
		if e.base != nil {
			base := e.base
			e.base = nil
			e.closeErr = base.Close()
		}
	}
	return e.closeErr
}

var _ meta.Engine = (*ReplicaStore)(nil)
var _ meta.Syncer = (*ReplicaStore)(nil)
var _ meta.Barrier = (*ReplicaStore)(nil)
