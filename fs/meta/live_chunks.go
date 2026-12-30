package meta

import (
	"context"
	"errors"

	"github.com/lfhy/compactfs/fs/chunk"
)

// ExcludeLiveChunkHashes 从调用者独占的候选集中去掉当前命名空间的固定块引用。
// 按 inode 检查，包含无目录项但仍被打开者持有的文件。只做内存查找，无回调、排序或磁盘 I/O。
// 调用者还必须保护在途读写、检查历史与其他保留根并完成持久化屏障，才能据此删除对象。
func (n *Namespace) ExcludeLiveChunkHashes(ctx context.Context, candidates map[string]struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, entry := range n.snapshot.Entries {
		for i, ref := range entry.Chunks {
			if i%1024 == 0 {
				if e := ctx.Err(); e != nil {
					return e
				}
			}
			if ref.Manifest != "" || ref.Codec == chunk.StagedCodec || ref.Codec == chunk.CDCCodec {
				return errors.New("fixed backend chunks required for local reclaim")
			}
			delete(candidates, ref.Hash)
			if len(candidates) == 0 {
				return nil
			}
		}
	}
	return ctx.Err()
}
