package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// LocalReclaimStats 记录本次打开私有卷期间的物理回收。丢弃的提示只会延迟回收，绝不能绕过引用检查。
type LocalReclaimStats struct {
	Batches, Removed, RemovedBytes, Dropped, Failures uint64
	// 启动复查按提示条数计，重复和仍有引用的提示也可完成检查。
	RecoveryQueued, RecoveryChecked uint64
	// 目录轮次与物理块删除分开计量，空目录没有数据字节。
	ShardSweeps, EmptyShardsRemoved uint64
}

// LocalReclaimStats 可与读写并发调用。未启用时各项均为零。
func (f *FileSystem) LocalReclaimStats() LocalReclaimStats {
	if f.reclaim == nil {
		return LocalReclaimStats{}
	}
	g := f.reclaim
	return LocalReclaimStats{
		Batches: g.batches.Load(), Removed: g.removed.Load(), RemovedBytes: g.bytes.Load(),
		Dropped: g.dropped.Load(), Failures: g.failures.Load(),
		RecoveryQueued: g.recoveryQueued.Load(), RecoveryChecked: g.recoveryChecked.Load(),
		ShardSweeps: g.shardSweeps.Load(), EmptyShardsRemoved: g.emptyShardsRemoved.Load(),
	}
}

// 每个在途操作只属于一个代次。后台切换到新一代后，等待旧代次退出，无须让新写入排在扫描之后。
type localUse struct {
	active  int
	drained chan struct{}
}

type localReclaimer struct {
	local        *backend.Local
	ns           *meta.Namespace
	syncMetadata func(context.Context) error
	hints        chan string
	cancel       context.CancelFunc
	done         chan struct{}
	finish       chan struct{}
	stopOnce     sync.Once
	err          error

	batches, removed, bytes, dropped, failures atomic.Uint64

	// 启动候选独立限量，不占用正常写入的提示队列。此锁也保护提交与关卷的交接。
	recoveryMu                      sync.Mutex
	recovery                        []string
	recoveryQueued, recoveryChecked atomic.Uint64

	// 后台协程独占扫描游标。启动和统计接口只通过原子状态与它交互。
	shardMaintenance                atomic.Bool
	shardSweeps, emptyShardsRemoved atomic.Uint64
	nextShard                       int
	nextSweep                       time.Time
	removedAtSweep                  uint64

	mu    sync.Mutex
	epoch *localUse
	// 未登记的键不参与本轮。nil 表示候选，非 nil 表示当前只在删除这一个键。
	targets  map[string]chan struct{}
	scanning atomic.Bool
}

const reclaimBatch = 1024

// MaxPrivateLocalRecovery 限制一次打开期间允许交给后台复查的历史候选数。
const MaxPrivateLocalRecovery = 4 * reclaimBatch

// QueuePrivateLocalRecovery 接收一次由卷拥有者在同一把独占锁下、开卷前完整
// 盘点得到的无引用地址。应在应用恢复成功后调用；返回成功只表示接受复查。
// 外部保留根、共享池、存在未知文件或未完成核验时不得提交。
func (f *FileSystem) QueuePrivateLocalRecovery(hashes []string) error {
	g := f.reclaim
	if g == nil {
		return errors.New("private local reclaim is disabled")
	}
	if len(hashes) > MaxPrivateLocalRecovery {
		return fmt.Errorf("private local recovery exceeds %d candidates", MaxPrivateLocalRecovery)
	}
	// 先验证整批，避免部分接受。只保留规范哈希本身，不借用调用者的大路径缓冲。
	owned := make([]string, len(hashes))
	for i, hash := range hashes {
		if err := chunk.ValidateHash(hash); err != nil {
			return err
		}
		owned[i] = strings.Clone(hash)
	}
	g.recoveryMu.Lock()
	defer g.recoveryMu.Unlock()
	select {
	case <-g.finish:
		return os.ErrClosed
	case <-g.done:
		return os.ErrClosed
	default:
	}
	if g.recovery != nil {
		return errors.New("private local recovery already submitted")
	}
	g.recovery = owned
	g.recoveryQueued.Store(uint64(len(owned)))
	return nil
}

// 正常工作和历史候选同时积压时各自至少获得半批的机会，空余名额交给另一侧。
func (g *localReclaimer) takeRecovery(normal int) []string {
	g.recoveryMu.Lock()
	defer g.recoveryMu.Unlock()
	n := min(len(g.recovery), max(reclaimBatch/2, reclaimBatch-normal))
	if n == 0 {
		return nil
	}
	batch := g.recovery[:n]
	g.recovery = g.recovery[n:]
	if len(g.recovery) == 0 {
		// 空切片保留已经提交的状态，不继续持有旧数组。
		g.recovery = []string{}
	}
	return batch
}

// 私有模式仅覆盖单一默认命名空间的同步本地块。历史、外部发布、远程对象及缓存各有独立的保留根。
func validatePrivateLocal(config Config, fixed bool) error {
	if !config.PrivateLocalReclaim {
		return nil
	}
	local, ok := config.Chunks.Backend.(*backend.Local)
	if !ok || local == nil || local.Root == "" || config.Metadata == nil || config.Metadata.Engine != meta.EngineBolt ||
		config.Namespace != nil || !fixed || !config.SyncBackend || config.Staging != nil || config.Cache != nil || config.Chunks.Cache != nil ||
		config.History != nil || config.MetadataBackup != nil {
		return errors.New("private local reclaim requires an exclusive local backend, owned bbolt metadata, fixed chunks, backend sync and no writeback, encoded cache, history or backup")
	}
	// 专用目录不能混入已有元数据备份或其他对象池。即便关闭了当前备份调度器，也不代表历史备份可以丢弃。
	entries, err := os.ReadDir(local.Root)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Name() != "chunks" || !e.IsDir() {
			return fmt.Errorf("private local reclaim: unexpected object root %q", e.Name())
		}
	}
	return nil
}

func newLocalReclaimer(f *FileSystem) (*localReclaimer, error) {
	ctx := context.Background()
	store := f.namespace.Store()
	engine, ok := store.Engine.(*meta.BoltEngine)
	if !ok {
		return nil, errors.New("private local reclaim requires bbolt")
	}
	names, err := meta.ReadNamespaces(ctx, engine)
	if err != nil {
		return nil, err
	}
	if id, ok := names[""]; !ok || id != "" || len(names) != 1 {
		return nil, errors.New("private local reclaim cannot share namespaces")
	}
	if err := store.WalkHistory(ctx, func(meta.HistoryVersion) error {
		return errors.New("private local reclaim refused retained history")
	}); err != nil {
		return nil, err
	}
	g := &localReclaimer{local: f.chunks.Backend.(*backend.Local), ns: f.namespace, syncMetadata: engine.Sync,
		hints: make(chan string, 4*reclaimBatch), epoch: &localUse{}, done: make(chan struct{}), finish: make(chan struct{})}
	return g, nil
}

func (g *localReclaimer) start() {
	ctx, cancel := context.WithCancel(context.Background())
	g.cancel = cancel
	go func() {
		defer close(g.done)
		defer cancel()
		if err := g.run(ctx); err != nil && err != ctx.Err() {
			// 只忽略单独的关闭取消。目录同步失败即使与取消同时出现也必须上报。
			g.failures.Add(1)
			g.err = err
		}
	}()
}

// 常规关闭时不再有新生产者。仅处理已经入队的有限批次，避免漏掉最后一次日志或清单改写。
func (g *localReclaimer) run(ctx context.Context) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-g.finish:
			// finish 关闭后不能接收新的启动批。此时只有当前协程继续操作恢复切片。
			for pending := len(g.hints) + len(g.recovery); pending > 0; pending -= reclaimBatch {
				if err := g.collect(ctx); err != nil {
					return err
				}
			}
			return nil
		case <-ticker.C:
			if err := g.collect(ctx); err != nil {
				return err
			}
			if g.shardMaintenance.Load() {
				if err := g.pruneIdleShards(ctx, time.Now()); err != nil {
					return err
				}
			}
		}
	}
}

func (g *localReclaimer) close() error {
	if g == nil {
		return nil
	}
	return g.finishWithin(5 * time.Second)
}

// 超时后取消等待中的操作，保留未确认的对象。仍要等本轮目录同步返回，才能安全释放元数据和卷锁。
func (g *localReclaimer) finishWithin(limit time.Duration) error {
	g.stopOnce.Do(func() {
		g.recoveryMu.Lock()
		close(g.finish)
		g.recoveryMu.Unlock()
		timer := time.NewTimer(limit)
		defer timer.Stop()
		select {
		case <-g.done:
		case <-timer.C:
			g.cancel()
			<-g.done
			g.err = errors.Join(g.err, context.DeadlineExceeded)
		}
	})
	return g.err
}

func (g *localReclaimer) enter() *localUse {
	g.mu.Lock()
	group := g.epoch
	group.active++
	g.mu.Unlock()
	return group
}

func (g *localReclaimer) leave(group *localUse) {
	g.mu.Lock()
	group.active--
	if group.active == 0 && group.drained != nil {
		close(group.drained)
	}
	g.mu.Unlock()
}

func (g *localReclaimer) advance(ctx context.Context) error {
	g.mu.Lock()
	old := g.epoch
	if old.active == 0 {
		g.mu.Unlock()
		return ctx.Err()
	}
	old.drained = make(chan struct{})
	g.epoch = &localUse{}
	g.mu.Unlock()
	select {
	case <-old.drained:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 只接受本实例替换或删除时交回的旧引用。队列满时保留物理对象，不向前台施加删除压力。
func (g *localReclaimer) retire(refs []chunk.Ref) {
	if g == nil {
		return
	}
	// 一次删除可能交回整份超大文件。队列满时不在提交者线程上遍历剩余引用。
	for i, r := range refs {
		if r.Hash == "" || r.Manifest != "" || r.Codec == chunk.StagedCodec || r.Codec == chunk.CDCCodec {
			continue
		}
		select {
		case g.hints <- r.Hash:
		default:
			g.dropped.Add(uint64(len(refs) - i))
			return
		}
	}
}

// 去重前撤回候选。仅当完全相同的内容已在 unlink 时等待其完成，随后正常探测或重新发布。
func (g *localReclaimer) protect(ctx context.Context, hash string) error {
	g.mu.Lock()
	wait, ok := g.targets[hash]
	if ok && wait == nil {
		delete(g.targets, hash)
	}
	// 目录清理只保护当前一个首字节分片。它与逐块回收在同一个后台协程中串行执行。
	if !ok && len(hash) == chunk.HashSize*2 {
		wait = g.targets[hash[:2]]
	}
	g.mu.Unlock()
	if wait == nil {
		return nil
	}
	select {
	case <-wait:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 只在实际扫描期间预取内容地址。调用者的代次覆盖对象探测、存储和元数据发布的整个区间。
func (f *FileSystem) putLocalChunk(ctx context.Context, raw []byte) (chunk.Ref, error) {
	if g := f.reclaim; g != nil && g.scanning.Load() {
		if e := g.protect(ctx, chunk.Hash(raw)); e != nil {
			return chunk.Ref{}, e
		}
	}
	return f.chunks.Put(ctx, raw)
}

// 同一个后台任务串行执行。先排空扫描前已开始的发布，再从命名空间排除当前引用。
// 成功同步元数据后再次排空已取到旧引用的读操作，最后才能在后台逐键回收。
func (g *localReclaimer) collect(ctx context.Context) error {
	n := min(len(g.hints), reclaimBatch)
	recovered := g.takeRecovery(n)
	n = min(n, reclaimBatch-len(recovered))
	if n+len(recovered) == 0 {
		return nil
	}
	candidates := make(map[string]struct{}, n+len(recovered))
	armed := make(map[string]chan struct{}, n+len(recovered))
	for _, h := range recovered {
		candidates[h] = struct{}{}
		armed[h] = nil
	}
	for i := 0; i < n; i++ {
		h := <-g.hints
		candidates[h] = struct{}{}
		armed[h] = nil
	}
	g.mu.Lock()
	g.targets = armed
	g.scanning.Store(true)
	g.mu.Unlock()
	defer func() { g.mu.Lock(); g.targets = nil; g.scanning.Store(false); g.mu.Unlock() }()
	if e := g.advance(ctx); e != nil {
		return e
	}
	if e := g.ns.ExcludeLiveChunkHashes(ctx, candidates); e != nil {
		return e
	}
	if len(candidates) > 0 {
		if e := g.syncMetadata(ctx); e != nil {
			if e == ctx.Err() {
				return e
			}
			return fmt.Errorf("reclaim metadata sync: %w", e)
		}
		if e := g.advance(ctx); e != nil {
			return e
		}
		if e := g.unlink(ctx, candidates); e != nil {
			return e
		}
	}
	g.batches.Add(1)
	g.recoveryChecked.Add(uint64(len(recovered)))
	return nil
}

// 只对独占根目录中的规范块文件操作。即使后续删除失败，也要同步已经变更的目录。
func (g *localReclaimer) unlink(ctx context.Context, candidates map[string]struct{}) (err error) {
	root, e := os.OpenRoot(g.local.Root)
	if e != nil {
		return e
	}
	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	dirs := make(map[string]bool)
	defer func() {
		for dir := range dirs {
			d, e := root.Open(dir)
			if e == nil {
				e = errors.Join(d.Sync(), d.Close())
			}
			if e != nil {
				err = errors.Join(err, e)
			}
		}
	}()
	for h := range candidates {
		if e := ctx.Err(); e != nil {
			return e
		}
		key, e := chunk.Key(h)
		if e != nil {
			return e
		}
		g.mu.Lock()
		if _, ok := g.targets[h]; !ok {
			g.mu.Unlock()
			continue
		}
		wait := make(chan struct{})
		g.targets[h] = wait
		g.mu.Unlock()
		info, e := root.Lstat(key)
		if e == nil {
			if !info.Mode().IsRegular() {
				e = errors.New("private reclaim refused non-regular chunk")
			} else {
				e = root.Remove(key)
			}
		}
		g.mu.Lock()
		delete(g.targets, h)
		close(wait)
		g.mu.Unlock()
		if errors.Is(e, os.ErrNotExist) {
			continue
		}
		if e != nil {
			return e
		}
		dirs[filepath.Dir(key)] = true
		g.removed.Add(1)
		g.bytes.Add(uint64(info.Size()))
	}
	return nil
}
