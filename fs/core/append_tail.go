package core

import (
	"context"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

// 一个卷只借存最后一次发布的堆内尾块。槽位只服务同句柄的紧接追加，不向普通读取返回数据。
type appendTail struct {
	owner *Handle
	index int
	ref   chunk.Ref
	raw   []byte
}

// 只接收已发布且未被覆盖的局部块。mmap 仍交给原 worker 释放，完整块和暂存写回均不占用槽位。
func (h *Handle) rememberAppend(job *pendingChunk, ref chunk.Ref) {
	f := h.fs
	if job.mapped || job.rawSize <= 0 || job.rawSize >= int64(f.splitter.Size) || cap(job.raw) > 256<<10 ||
		len(job.raw) != f.splitter.Size || ref.RawSize != job.rawSize || ref.Manifest != "" ||
		f.staging != nil || f.history != nil || !f.syncBackend || f.chunks.Cache != nil || f.decoded == nil {
		return
	}
	if _, ok := f.chunks.Backend.(*backend.Local); !ok {
		return
	}
	f.tail.Store(&appendTail{owner: h, index: job.index, ref: ref, raw: job.raw})
	job.raw = nil
}

// 持有同一个句柄锁时核对 inode、尾块位置和完整引用。获取独占所有权之后才可复写，失配回到正常读取。
func (h *Handle) takeAppend(ctx context.Context, index int) []byte {
	f := h.fs
	item := f.tail.Load()
	if item == nil || item.owner != h || item.index != index || ctx.Err() != nil || index >= len(h.entry.Chunks) || h.entry.Chunks[index] != item.ref ||
		int64(index)*int64(f.splitter.Size)+item.ref.RawSize != h.entry.Size || !f.tail.CompareAndSwap(item, nil) {
		return nil
	}
	if chunk.Hash(item.raw[:item.ref.RawSize]) != item.ref.Hash {
		return nil
	}
	clear(item.raw[item.ref.RawSize:])
	return item.raw
}

// 不让单个槽位把已关闭句柄及其所有索引保留到卷关闭。
func (h *Handle) dropAppend() {
	if item := h.fs.tail.Load(); item != nil && item.owner == h {
		h.fs.tail.CompareAndSwap(item, nil)
	}
}
