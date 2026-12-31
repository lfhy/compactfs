package core

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

// 先用关闭自动回收的实例留下两个旧块，再从新实例提交启动复查。
// 跨越多个批次的重复提示只删除物理文件一次，绝不能影响保留的文件。
func TestPrivateLocalRecoveryBoundaries(t *testing.T) {
	root := t.TempDir()
	f, objects := newPrivateTestFS(t, root, false)
	ctx := t.Context()
	old, unlisted, current := []byte("retired"), []byte("ignored"), []byte("present")
	file, err := f.CreateFile(ctx, 1, "row", 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range [][]byte{old, unlisted, current} {
		writePrivateBlock(t, file, v)
	}
	if err = file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err = f.QueuePrivateLocalRecovery([]string{chunk.Hash(old)}); err == nil {
		t.Fatal("disabled recovery")
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	// 确认每个候选在提交前确实存在，不能把错误长度生成的空候选误当成删除成功。
	for _, payload := range [][]byte{old, unlisted, current} {
		key, _ := chunk.Key(chunk.Hash(payload))
		obj, err := objects.Stat(ctx, key)
		if err != nil || obj.Size != int64(len(payload)) {
			t.Fatalf("missing seed: size=%d err=%v", obj.Size, err)
		}
	}
	live, _ := newPrivateTestFS(t, root, true)
	if err := live.QueuePrivateLocalRecovery([]string{chunk.Hash(old), "not-a-canonical-hash"}); err == nil {
		t.Fatal("malformed candidate")
	}
	if err := live.QueuePrivateLocalRecovery(make([]string, MaxPrivateLocalRecovery+1)); err == nil {
		t.Fatal("unbounded queue")
	}
	if live.LocalReclaimStats().RecoveryQueued != 0 {
		t.Fatal("accepted partial batch")
	}
	batch := make([]string, MaxPrivateLocalRecovery)
	for i := range batch {
		batch[i] = chunk.Hash(current)
	}
	batch[0] = chunk.Hash(old)
	batch[len(batch)-1] = batch[0]
	if err = live.QueuePrivateLocalRecovery(batch); err != nil {
		t.Fatal(err)
	}
	for i := range batch {
		batch[i] = chunk.Hash(unlisted)
	}
	if err = live.QueuePrivateLocalRecovery(batch); err == nil {
		t.Fatal("duplicate inventory accepted")
	}
	// 立即关闭也必须等待已接受的启动候选，不需要等定时器。
	if err = live.Close(); err != nil {
		t.Fatal(err)
	}
	if err = live.QueuePrivateLocalRecovery(nil); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
	s := live.LocalReclaimStats()
	if s.RecoveryQueued != MaxPrivateLocalRecovery || s.RecoveryChecked != s.RecoveryQueued || s.Removed != 1 || s.Dropped != 0 || s.Batches != 4 || s.Failures != 0 {
		t.Fatalf("recovery stats: %+v", s)
	}
	check := func(data []byte, want bool) {
		t.Helper()
		k, _ := chunk.Key(chunk.Hash(data))
		_, e := objects.Stat(ctx, k)
		if want && e != nil || !want && !errors.Is(e, backend.ErrNotFound) {
			t.Fatalf("chunk want=%t: %v", want, e)
		}
	}
	check(old, false)
	check(current, true)
	check(unlisted, true)
	reopened, _ := newPrivateTestFS(t, root, false)
	row, err := reopened.OpenFile(ctx, 1, "row")
	if err != nil {
		t.Fatal(err)
	}
	readPrivateBlock(t, row, current)
	if err = row.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// 等后台已登记候选后再复用同一内容。去重前撤销必须覆盖启动候选。
func TestPrivateLocalRecoveryReusedBeforeUnlink(t *testing.T) {
	root := t.TempDir()
	ctx := t.Context()
	data := bytes.Repeat([]byte("a"), 4096)
	seed, _ := newPrivateTestFS(t, root, false)
	file, e := seed.CreateFile(ctx, 1, "row", 0)
	if e != nil {
		t.Fatal(e)
	}
	writePrivateBlock(t, file, data)
	writePrivateBlock(t, file, bytes.Repeat([]byte("b"), 4096))
	if e = file.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if e = seed.Close(); e != nil {
		t.Fatal(e)
	}
	next, _ := newPrivateTestFS(t, root, true)
	g := next.reclaim
	group := g.enter()
	release := sync.OnceFunc(func() { g.leave(group) })
	defer release()
	if e = next.QueuePrivateLocalRecovery([]string{chunk.Hash(data)}); e != nil {
		t.Fatal(e)
	}
	awaitPrivateScan(t, g)
	republished, e := next.OpenFile(ctx, 1, "row")
	if e != nil {
		t.Fatal(e)
	}
	writePrivateBlock(t, republished, data)
	release()
	readPrivateBlock(t, republished, data)
	if e = republished.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if e = next.Close(); e != nil {
		t.Fatal(e)
	}
	s := next.LocalReclaimStats()
	if s.Removed != 1 || s.RecoveryChecked != 1 {
		t.Fatalf("republish stats: %+v", s)
	}
	reopened, _ := newPrivateTestFS(t, root, false)
	file, e = reopened.OpenFile(ctx, 1, "row")
	if e != nil {
		t.Fatal(e)
	}
	readPrivateBlock(t, file, data)
	if e = file.Close(ctx); e != nil {
		t.Fatal(e)
	}
}

func TestPrivateLocalRecoverySharesBatch(t *testing.T) {
	f, _ := newPrivateTestFS(t, t.TempDir(), false)
	g, e := newLocalReclaimer(f)
	if e != nil {
		t.Fatal(e)
	}
	// 先把两队列填满再启动，避免计时依赖。
	hash := chunk.Hash([]byte("absent"))
	batch := make([]string, MaxPrivateLocalRecovery)
	for i := range batch {
		batch[i] = hash
		g.retire([]chunk.Ref{{Hash: hash}})
	}
	g.recovery = batch
	g.recoveryQueued.Store(uint64(len(batch)))
	if e = g.collect(t.Context()); e != nil {
		t.Fatal(e)
	}
	if len(g.hints) != cap(g.hints)-reclaimBatch/2 || g.recoveryChecked.Load() != reclaimBatch/2 {
		t.Fatal("one queue starved")
	}
	g.start()
	if e = g.close(); e != nil {
		t.Fatal(e)
	}
	if g.recoveryChecked.Load() != MaxPrivateLocalRecovery || len(g.hints) != 0 || g.batches.Load() != 8 {
		t.Fatal("shutdown left pending recovery")
	}
}

// 关卷与提交竞争时，成功返回的批次不得漏掉，不得有两个提交者共同获准。
func TestPrivateLocalRecoveryCloseRace(t *testing.T) {
	for range 8 {
		f, _ := newPrivateTestFS(t, t.TempDir(), true)
		var accepted atomic.Uint64
		var all sync.WaitGroup
		start := make(chan struct{})
		for range 8 {
			all.Go(func() {
				<-start
				if err := f.QueuePrivateLocalRecovery([]string{chunk.Hash([]byte("stale"))}); err == nil {
					accepted.Add(1)
				}
			})
		}
		all.Go(func() {
			<-start
			if e := f.Close(); e != nil {
				t.Error(e)
			}
		})
		close(start)
		all.Wait()
		stats := f.LocalReclaimStats()
		if accepted.Load() > 1 || stats.RecoveryQueued != accepted.Load() || stats.RecoveryChecked != accepted.Load() {
			t.Fatalf("accepted=%d stats=%+v", accepted.Load(), stats)
		}
	}
}

// 元数据同步报错时保留所有候选，不能把尝试过的提示记录为已完成。
func TestPrivateLocalRecoveryBarrierFailure(t *testing.T) {
	f, _ := newPrivateTestFS(t, t.TempDir(), false)
	g, e := newLocalReclaimer(f)
	if e != nil {
		t.Fatal(e)
	}
	data := []byte("preserve")
	hash := chunk.Hash(data)
	k, _ := chunk.Key(hash)
	if e = g.local.PutImmutable(t.Context(), k, bytes.NewReader(data), int64(len(data))); e != nil {
		t.Fatal(e)
	}
	g.recovery = []string{hash}
	failed := errors.New("metadata refused sync")
	g.syncMetadata = func(context.Context) error { return failed }
	g.start()
	if e = g.finishWithin(4 * time.Second); !errors.Is(e, failed) {
		t.Fatalf("barrier: %v", e)
	}
	if _, e = g.local.Stat(t.Context(), k); e != nil || g.recoveryChecked.Load() != 0 || g.failures.Load() != 1 {
		t.Fatalf("unexpected removal: %v", e)
	}
}
