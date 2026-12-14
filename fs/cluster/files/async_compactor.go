package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
)

// CompactionNamespace is the exact metadata surface used by AsyncCompactor.
// ReplaceChunk is the distributed compare-and-swap boundary; the worker never
// uses a process-local lock as a namespace-consistency mechanism.
type CompactionNamespace interface {
	Snapshot() meta.Snapshot
	GetChunk(uint64, int) (meta.Entry, chunk.Ref, error)
	ReplaceChunk(context.Context, uint64, int, chunk.Ref, chunk.Ref) (bool, error)
}

// CompactionPlacement is the placement surface used by AsyncCompactor. The
// concrete placement Store implements these methods, including RF3 receipts,
// Authority admission and native index Sync inside ReplaceRepresentation.
type CompactionPlacement interface {
	NamespaceID() string
	Lookup(context.Context, string) (clusterstore.Record, error)
	Get(context.Context, string) (io.ReadCloser, error)
	ReplaceRepresentation(context.Context, string, clusterstore.Record, clusterdata.Descriptor, io.Reader) (clusterstore.Record, error)
}

// CompactTask identifies one immutable namespace reference. A task is only a
// scheduling hint: every attempt rereads the namespace and placement state
// before changing either one.
type CompactTask struct {
	Inode uint64
	Index int
	Ref   chunk.Ref
}

// CompactionStats is a process-local diagnostic snapshot. Counters describe
// scheduler and worker activity only; they are never used as a consistency
// decision or a replacement for placement/namespace CAS.
type CompactionStats struct {
	Enqueued  uint64
	Dropped   uint64
	Scanned   uint64
	Attempts  uint64
	Completed uint64
	Failures  uint64
}

// CompactionWorker is the narrow lifecycle/scheduling surface Server needs.
// Keeping it separate allows tests and embedders to provide an independently
// owned worker without making the Files service depend on its implementation.
type CompactionWorker interface {
	Enqueue(CompactTask) bool
	Close(context.Context) error
}

// AsyncCompactorConfig controls the independent bounded persistence worker.
// Workers and queue capacity are local scheduling limits, not distributed
// consistency controls. A full queue is safe because periodic scans recover
// dropped hints.
type AsyncCompactorConfig struct {
	Namespace    CompactionNamespace
	Placement    CompactionPlacement
	Codec        codec.Codec
	Workers      int
	QueueDepth   int
	ScanLimit    int
	ScanInterval time.Duration
	// QuietPeriod delays a queued compaction until no new raw-first hint has
	// arrived for this duration. Raw-first foreground commits stay on the
	// durable raw path while a write burst is active; the bounded scanner still
	// recovers dropped hints. Zero selects the production default.
	QuietPeriod time.Duration
	MaxAttempts int
	RetryDelay  time.Duration
	Gate        func(context.Context) error
}

const defaultCompactionQuietPeriod = 100 * time.Millisecond

// AsyncCompactor compacts raw placement representations after the namespace
// has already durably committed the raw reference. It owns no foreground
// handles and must be closed before its namespace or placement dependencies.
type AsyncCompactor struct {
	namespace    CompactionNamespace
	placement    CompactionPlacement
	codec        codec.Codec
	gate         func(context.Context) error
	scanLimit    int
	scanInterval time.Duration
	quietPeriod  time.Duration
	maxAttempts  int
	retryDelay   time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	queue  chan CompactTask
	wg     sync.WaitGroup

	mu    sync.Mutex
	known map[string]struct{}
	// lastEnqueue is a local scheduling hint only. It never participates in
	// namespace or placement consistency; every compaction rereads both and
	// uses the existing expected-reference CAS.
	lastEnqueue time.Time
	stats       compactionStats
}

type compactionStats struct {
	enqueued  atomic.Uint64
	dropped   atomic.Uint64
	scanned   atomic.Uint64
	attempts  atomic.Uint64
	completed atomic.Uint64
	failures  atomic.Uint64
}

func NewAsyncCompactor(cfg AsyncCompactorConfig) (*AsyncCompactor, error) {
	if cfg.Namespace == nil || cfg.Placement == nil || cfg.Codec == nil {
		return nil, errors.New("compactor namespace, placement and codec are required")
	}
	if cfg.Codec.Name() == "" || cfg.Codec.Name() == "raw" {
		return nil, errors.New("compactor codec must be a non-raw representation")
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.Workers > 32 {
		return nil, errors.New("compactor workers exceed limit")
	}
	if cfg.QueueDepth <= 0 {
		cfg.QueueDepth = 64
	}
	if cfg.QueueDepth > 4096 {
		return nil, errors.New("compactor queue exceeds limit")
	}
	if cfg.ScanLimit <= 0 {
		cfg.ScanLimit = 4096
	}
	if cfg.ScanLimit > 1_000_000 {
		return nil, errors.New("compactor scan limit exceeds one million objects")
	}
	if cfg.ScanInterval <= 0 {
		cfg.ScanInterval = 5 * time.Second
	}
	if cfg.QuietPeriod <= 0 {
		cfg.QuietPeriod = defaultCompactionQuietPeriod
	}
	if cfg.QuietPeriod > time.Minute {
		return nil, errors.New("compactor quiet period exceeds one minute")
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 4
	}
	if cfg.MaxAttempts > 16 {
		return nil, errors.New("compactor retry attempts exceed limit")
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = 100 * time.Millisecond
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &AsyncCompactor{
		namespace:    cfg.Namespace,
		placement:    cfg.Placement,
		codec:        cfg.Codec,
		gate:         cfg.Gate,
		scanLimit:    cfg.ScanLimit,
		scanInterval: cfg.ScanInterval,
		quietPeriod:  cfg.QuietPeriod,
		maxAttempts:  cfg.MaxAttempts,
		retryDelay:   cfg.RetryDelay,
		ctx:          ctx,
		cancel:       cancel,
		queue:        make(chan CompactTask, cfg.QueueDepth),
		known:        make(map[string]struct{}, cfg.QueueDepth),
	}
	c.wg.Add(cfg.Workers + 1)
	for i := 0; i < cfg.Workers; i++ {
		go c.worker()
	}
	go c.scanner()
	return c, nil
}

// Enqueue adds a best-effort hint. False means only that the bounded local
// scheduler was full or stopping; the scanner will rediscover the raw ref.
func (c *AsyncCompactor) Enqueue(task CompactTask) bool {
	if c == nil || task.Inode == 0 || task.Index < 0 || task.Ref.Hash == "" || task.Ref.Codec != "raw" {
		return false
	}
	key := compactTaskKey(task)
	c.mu.Lock()
	if _, exists := c.known[key]; exists {
		c.mu.Unlock()
		return true
	}
	// Keep queue admission and timestamp publication under the same local
	// mutex. A worker that receives the task cannot observe a zero/stale
	// timestamp and skip the quiet period before this enqueue is recorded.
	select {
	case c.queue <- task:
		c.known[key] = struct{}{}
		c.lastEnqueue = time.Now()
		c.stats.enqueued.Add(1)
		c.mu.Unlock()
		return true
	case <-c.ctx.Done():
		c.mu.Unlock()
		return false
	default:
		c.stats.dropped.Add(1)
		c.mu.Unlock()
		return false
	}
}

// ScanOnce queues current raw references and is exported for bounded restart
// recovery tests and operators. It never mutates namespace or placement state.
func (c *AsyncCompactor) ScanOnce(ctx context.Context) (int, error) {
	if c == nil {
		return 0, errors.New("nil compactor")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	snapshot := c.namespace.Snapshot()
	queued := 0
	seen := 0
	for inode, entry := range snapshot.Entries {
		for index, ref := range entry.Chunks {
			if ref.Codec != "raw" || ref.Hash == "" {
				continue
			}
			if seen >= c.scanLimit {
				return queued, nil
			}
			seen++
			c.stats.scanned.Add(1)
			if c.Enqueue(CompactTask{Inode: inode, Index: index, Ref: ref}) {
				queued++
			}
		}
	}
	return queued, nil
}

func (c *AsyncCompactor) scanner() {
	defer c.wg.Done()
	_, _ = c.ScanOnce(c.ctx)
	ticker := time.NewTicker(c.scanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			// A queued or in-flight task already came from a committed raw
			// reference. Taking another full namespace snapshot while the
			// worker is busy only duplicates allocation and competes with the
			// foreground raw path. Keep the periodic scan as the recovery
			// boundary, but defer this tick until the local work has drained.
			if c.hasPendingWork() {
				continue
			}
			_, _ = c.ScanOnce(c.ctx)
		}
	}
}

func (c *AsyncCompactor) hasPendingWork() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.known) != 0
}

func (c *AsyncCompactor) worker() {
	defer c.wg.Done()
	for {
		select {
		case <-c.ctx.Done():
			return
		case task := <-c.queue:
			key := compactTaskKey(task)
			if !c.waitForQuietPeriod() {
				c.forget(key)
				return
			}
			c.compactWithRetry(task)
			c.forget(key)
		}
	}
}

// waitForQuietPeriod keeps compaction out of an active foreground write burst.
// It is intentionally a local scheduler gate: correctness never depends on
// it, because dropped hints are recovered by ScanOnce and compact rereads the
// current raw reference before the distributed CAS.
func (c *AsyncCompactor) waitForQuietPeriod() bool {
	for {
		c.mu.Lock()
		quietPeriod, lastEnqueue := c.quietPeriod, c.lastEnqueue
		c.mu.Unlock()
		if quietPeriod <= 0 || lastEnqueue.IsZero() {
			return c.ctx.Err() == nil
		}
		wait := time.Until(lastEnqueue.Add(quietPeriod))
		if wait <= 0 {
			return c.ctx.Err() == nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-c.ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return false
		case <-timer.C:
			// A newer enqueue may have reset the quiet window while this
			// timer was running. Re-read the timestamp before proceeding.
		}
	}
}

func (c *AsyncCompactor) compactWithRetry(task CompactTask) {
	for attempt := 0; attempt < c.maxAttempts; attempt++ {
		c.stats.attempts.Add(1)
		if err := c.compact(c.ctx, task); err == nil {
			c.stats.completed.Add(1)
			return
		} else if c.ctx.Err() != nil {
			return
		}
		if attempt+1 == c.maxAttempts {
			c.stats.failures.Add(1)
			return
		}
		delay := c.retryDelay << min(attempt, 6)
		timer := time.NewTimer(delay)
		select {
		case <-c.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// Stats returns a lock-free snapshot of local scheduler and worker activity.
// A dropped hint is safe because ScanOnce rediscoveries are counted
// separately; callers must not treat these counters as durable progress.
func (c *AsyncCompactor) Stats() CompactionStats {
	if c == nil {
		return CompactionStats{}
	}
	return CompactionStats{
		Enqueued:  c.stats.enqueued.Load(),
		Dropped:   c.stats.dropped.Load(),
		Scanned:   c.stats.scanned.Load(),
		Attempts:  c.stats.attempts.Load(),
		Completed: c.stats.completed.Load(),
		Failures:  c.stats.failures.Load(),
	}
}

func (c *AsyncCompactor) compact(ctx context.Context, task CompactTask) error {
	_, current, err := c.namespace.GetChunk(task.Inode, task.Index)
	if errors.Is(err, meta.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if current != task.Ref || current.Codec != "raw" {
		return nil
	}
	key, err := chunk.Key(current.Hash)
	if err != nil {
		return err
	}
	canonical, err := c.placement.Lookup(ctx, key)
	if errors.Is(err, backend.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if canonical.Descriptor.RawHash != current.Hash || canonical.Descriptor.RawSize != current.RawSize {
		return errors.New("placement canonical raw identity mismatch")
	}
	if canonical.Descriptor.Codec != "raw" {
		return c.replaceNamespace(ctx, task, current, canonical.Reference())
	}
	reader, err := c.placement.Get(ctx, key)
	if err != nil {
		return err
	}
	encoded, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return err
	}
	raw, err := chunk.DecodeVerified(ctx, canonical.Reference(), encoded)
	if err != nil {
		return err
	}
	if int64(len(raw)) != current.RawSize || chunk.Hash(raw) != current.Hash {
		return errors.New("raw compaction source identity mismatch")
	}
	var compacted bytes.Buffer
	if c.gate != nil {
		if err := c.gate(ctx); err != nil {
			return err
		}
	}
	if _, err := c.codec.Encode(ctx, raw, &compacted); err != nil {
		return err
	}
	if compacted.Len() < 1 || int64(compacted.Len()) >= current.RawSize {
		return nil
	}
	descriptor, err := clusterdata.NewScopedDescriptor(c.placement.NamespaceID(), current.Hash, current.RawSize, c.codec.Name(), compacted.Bytes())
	if err != nil {
		return err
	}
	replacement, err := c.placement.ReplaceRepresentation(ctx, key, canonical, descriptor, bytes.NewReader(compacted.Bytes()))
	if errors.Is(err, clusterstore.ErrPlacementChanged) {
		return nil
	}
	if err != nil {
		return err
	}
	return c.replaceNamespace(ctx, task, current, replacement.Reference())
}

func (c *AsyncCompactor) replaceNamespace(ctx context.Context, task CompactTask, expected, replacement chunk.Ref) error {
	if replacement.Hash != expected.Hash || replacement.RawSize != expected.RawSize || replacement.Codec == "raw" {
		return errors.New("invalid compacted namespace reference")
	}
	if c.gate != nil {
		if err := c.gate(ctx); err != nil {
			return err
		}
	}
	_, err := c.namespace.ReplaceChunk(ctx, task.Inode, task.Index, expected, replacement)
	if errors.Is(err, meta.ErrNotFound) {
		return nil
	}
	return err
}

func (c *AsyncCompactor) forget(key string) {
	c.mu.Lock()
	delete(c.known, key)
	c.mu.Unlock()
}

func compactTaskKey(task CompactTask) string {
	return fmt.Sprintf("%d/%d/%s/%s/%s", task.Inode, task.Index, task.Ref.Hash, task.Ref.DataVolumeID, task.Ref.EncodedHash)
}

// Close stops scanning and joins every worker before returning. The supplied
// context bounds waiting, but callers must keep the dependencies alive until a
// successful Close because an in-flight codec or placement RPC may still own
// them after a timed-out wait.
func (c *AsyncCompactor) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.cancel()
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
