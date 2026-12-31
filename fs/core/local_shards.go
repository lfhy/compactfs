package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

// StartPrivateLocalShardCleanup 只允许已完成持锁盘点、并提交启动候选的独占卷调用。
// 不等待扫描完成。正常关卷无需追完空目录清理，下次开启时再检查。
func (f *FileSystem) StartPrivateLocalShardCleanup() error {
	g := f.reclaim
	if g == nil {
		return errors.New("private local reclaim is disabled")
	}
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		return backend.ErrNotSupported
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
	if g.recovery == nil {
		return errors.New("empty shard cleanup requires a verified private local inventory")
	}
	g.shardMaintenance.Store(true)
	return nil
}

// 日常块回收优先。每个定时周期至多扫描四个首字节分片，每片只有 256 个合法叶目录。
// 一轮结束后，在有新物理删除且冷却时间结束时才重新开始。
func (g *localReclaimer) pruneIdleShards(ctx context.Context, now time.Time) error {
	if g.nextShard == 0 {
		if !g.nextSweep.IsZero() && (now.Before(g.nextSweep) || g.removedAtSweep == g.removed.Load()) {
			return nil
		}
		g.removedAtSweep = g.removed.Load()
	}
	for range 4 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-g.finish:
			return nil
		default:
		}
		prefix := fmt.Sprintf("%02x", g.nextShard)
		done, err := g.pruneShard(ctx, prefix)
		if err != nil || !done {
			return err
		}
		g.nextShard++
		if g.nextShard == 256 {
			g.nextShard = 0
			g.nextSweep = now.Add(10 * time.Minute)
			g.shardSweeps.Add(1)
			return nil
		}
	}
	return nil
}

// 不等待正在进行的 I/O。空闲时切入一个极短的发布屏障，防止同分片的
// O_TMPFILE 已经创建、尚未链接最终名称时，所在目录被当作空目录移除。
func (g *localReclaimer) pruneShard(ctx context.Context, prefix string) (bool, error) {
	g.mu.Lock()
	if g.epoch.active != 0 {
		g.mu.Unlock()
		return false, nil
	}
	wait := make(chan struct{})
	g.targets = map[string]chan struct{}{prefix: wait}
	g.scanning.Store(true)
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.targets = nil
		g.scanning.Store(false)
		close(wait)
		g.mu.Unlock()
	}()
	removed, err := g.local.PruneEmptyShardLeaves(ctx, "chunks/"+chunk.HashAlgorithm+"/"+prefix)
	g.emptyShardsRemoved.Add(uint64(removed))
	return true, err
}
