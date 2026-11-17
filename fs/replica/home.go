package replica

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/lfhy/compactfs/fs/meta"
)

// HomeEngine adapts one eventual HomeWriter to Namespace persistence. Every
// successful Update includes both the metadata and its outbox event in a local
// durability boundary. It deliberately does not implement meta.AsyncUpdater.
// Callbacks must not re-enter this engine.
type HomeEngine struct {
	base     meta.Engine
	home     *meta.HomeWriter
	mu       sync.Mutex
	failure  error
	closed   bool
	closeErr error
}

// NewHomeEngine transfers ownership of base only on success. The Home identity
// and sequence belong to meta.HomeWriter; this adapter owns serialization of
// reads, barriers, writes and shutdown. It starts no delivery or network work.
func NewHomeEngine(ctx context.Context, base meta.Engine, config meta.HomeConfig) (*HomeEngine, error) {
	home, err := meta.NewHomeWriter(ctx, base, config)
	if err != nil {
		return nil, err
	}
	return &HomeEngine{base: base, home: home}, nil
}

// Base returns the borrowed native engine for outbox delivery and coordinated
// capture. Direct access bypasses Home admission; callers may update delivery
// bookkeeping but must not mutate namespace data or close it. Stop borrowed
// users before closing HomeEngine.
func (e *HomeEngine) Base() meta.Engine { return e.base }

func (e *HomeEngine) available(ctx context.Context) error {
	if e.closed {
		return meta.ErrHomeUnavailable
	}
	if e.failure != nil {
		return errors.Join(meta.ErrHomeUnavailable, e.failure)
	}
	return ctx.Err()
}

func (e *HomeEngine) View(ctx context.Context, fn func(meta.ReadTx) error) error {
	if fn == nil {
		return meta.ErrHomeWriter
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(ctx); err != nil {
		return err
	}
	return e.base.View(ctx, fn)
}

func (e *HomeEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	if fn == nil {
		return meta.ErrHomeWriter
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(ctx); err != nil {
		return err
	}
	commit, err := e.home.Mutate(ctx, fn)
	if err != nil && (commit.Event.Sequence != 0 || errors.Is(err, meta.ErrHomeUnavailable)) {
		// A transaction or its durability result is uncertain. Namespace must
		// retain its old RAM state and reject further operations until reopen.
		e.failure = err
	}
	return err
}

// Barrier waits for earlier Home mutations, including their durability checks.
// It does not imply remote delivery or acknowledgements.
func (e *HomeEngine) Barrier(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(ctx); err != nil {
		return err
	}
	if barrier, ok := e.base.(meta.Barrier); ok {
		if err := barrier.Barrier(ctx); err != nil {
			e.failure = err
			return err
		}
		return nil
	}
	if err := e.base.View(ctx, func(meta.ReadTx) error { return nil }); err != nil {
		e.failure = err
		return err
	}
	return nil
}

// Sync establishes a local durability boundary. Remote outbox delivery has its
// own explicit acknowledgement boundary and is not part of this method.
func (e *HomeEngine) Sync(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(ctx); err != nil {
		return err
	}
	// NewHomeWriter requires Syncer before construction can succeed.
	if err := e.base.(meta.Syncer).Sync(ctx); err != nil {
		e.failure = err
		return errors.Join(meta.ErrHomeUnavailable, err)
	}
	return nil
}

// Position returns the pinned Home identity and locally durable engine cursor.
// Namespace may still be publishing a completed Update into its RAM indexes;
// this cursor alone does not establish a Namespace RAM publication boundary.
func (e *HomeEngine) Position(ctx context.Context) (meta.MutationPosition, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(ctx); err != nil {
		return meta.MutationPosition{}, err
	}
	config := e.home.Config()
	return meta.MutationPosition{HomeIncarnation: config.HomeIncarnation, HomeEpoch: config.HomeEpoch, Sequence: e.home.Sequence()}, nil
}

// Snapshot captures base while excluding Home mutations and shutdown. Earlier
// Home updates are already locally durable; the native Snapshotter owns any
// further source synchronization it requires. A snapshot or destination error
// does not poison Home admission.
func (e *HomeEngine) Snapshot(ctx context.Context, w io.Writer) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(ctx); err != nil {
		return err
	}
	snapshotter, ok := e.base.(meta.Snapshotter)
	if !ok {
		return errors.New("base metadata engine cannot snapshot")
	}
	return snapshotter.Snapshot(ctx, w)
}

// CaptureMutationSnapshot produces a namespace-only replica bootstrap stream.
// It excludes Home mutations and shutdown until the borrowed writer returns.
// The caller must first stop exports or quiesce every file service and drain
// staged data; this gate alone does not coordinate core or Namespace RAM.
// Transmission must happen after capture, outside Home admission. Destination
// errors do not poison Home, but a failed source Sync requires recovery.
func (e *HomeEngine) CaptureMutationSnapshot(ctx context.Context, w io.Writer, limits meta.MutationSnapshotLimits) (meta.MutationSnapshotInfo, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.available(ctx); err != nil {
		return meta.MutationSnapshotInfo{}, err
	}
	info, err := meta.CaptureMutationSnapshot(ctx, e.base, e.home.Config(), w, limits)
	if errors.Is(err, meta.ErrHomeUnavailable) {
		e.failure = err
	}
	return info, err
}

// Close waits for admitted operations, releases Home ownership and closes the
// native engine exactly once. Borrowed users must already have stopped.
func (e *HomeEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.closed {
		e.closed = true
		e.closeErr = errors.Join(e.home.Close(), e.base.Close())
	}
	return e.closeErr
}

var _ meta.Engine = (*HomeEngine)(nil)
var _ meta.Syncer = (*HomeEngine)(nil)
var _ meta.Barrier = (*HomeEngine)(nil)
var _ meta.Snapshotter = (*HomeEngine)(nil)
