//go:build linux || darwin

package core

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

// 自动回收本身不等于允许清理目录，应用提供持锁盘点并显式启用后才开始。
func TestPrivateLocalShardLifecycle(t *testing.T) {
	root := t.TempDir()
	f, b := newPrivateTestFS(t, root, true)
	if err := f.StartPrivateLocalShardCleanup(); err == nil {
		t.Fatal("missing audit accepted")
	}
	path := filepath.Join(b.Root, "chunks", chunk.HashAlgorithm, "00", "00")
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := f.QueuePrivateLocalRecovery(nil); err != nil {
		t.Fatal(err)
	}
	if err := f.StartPrivateLocalShardCleanup(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(6 * time.Second)
	for f.LocalReclaimStats().EmptyShardsRemoved == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("worker didn't prune %+v", f.LocalReclaimStats())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty directory still present: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.StartPrivateLocalShardCleanup(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("restart after close: %v", err)
	}
}

// 写入者已经开始时清理须让行。分片已被清理者保护时，只暂停同一首字节的发布。
func TestPrivateLocalShardPublicationFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f, b := newPrivateTestFS(t, t.TempDir(), false)
	if e := f.StartPrivateLocalShardCleanup(); e == nil {
		t.Fatal("maintenance disabled")
	}
	g, err := newLocalReclaimer(f)
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte("shard with active publication")
	h := chunk.Hash(raw)
	name := filepath.Join(b.Root, "chunks", chunk.HashAlgorithm, h[:2], h[2:4])
	if err = os.MkdirAll(name, 0700); err != nil {
		t.Fatal(err)
	}
	active := g.enter()
	if ok, e := g.pruneShard(ctx, h[:2]); e != nil || ok {
		t.Fatalf("entered busy directory %t %v", ok, e)
	}
	g.leave(active)
	if _, err = os.Stat(name); err != nil {
		t.Fatal(err)
	}
	wait := make(chan struct{})
	g.targets = map[string]chan struct{}{h[:2]: wait}
	blocked, stop := context.WithCancel(ctx)
	stop()
	if e := g.protect(blocked, h); !errors.Is(e, context.Canceled) {
		t.Fatalf("same prefix: %v", e)
	}
	other := []byte("other")
	for chunk.Hash(other)[:2] == h[:2] {
		other = append(other, 1)
	}
	if e := g.protect(ctx, chunk.Hash(other)); e != nil {
		t.Fatal(e)
	}
	close(wait)
	g.targets = nil
	if ok, e := g.pruneShard(ctx, h[:2]); e != nil || !ok {
		t.Fatalf("idle: %t %v", ok, e)
	}
	if _, err = os.Stat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

// 重复发布同一地址时主动尝试回收空目录，交错完成创建、去重和并发重用。
func TestPrivateLocalShardConcurrentPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	f, b := newPrivateTestFS(t, t.TempDir(), true)
	data := bytes.Repeat([]byte("fixed"), 500)
	hash := chunk.Hash(data)
	path := filepath.Join(b.Root, "chunks", chunk.HashAlgorithm, hash[:2], hash[2:4])
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	// 关闭默认计时器，单独驱动相同的分片检查，测试结束前不再发起新操作。
	g := f.reclaim
	if err := g.close(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			<-ready
			for range 32 {
				ticket := g.enter()
				ref, e := f.putLocalChunk(ctx, data)
				g.leave(ticket)
				if e != nil || ref.Hash != hash {
					t.Errorf("publish %v", e)
					return
				}
			}
		})
	}
	close(ready)
	for range 96 {
		if _, e := g.pruneShard(ctx, hash[:2]); e != nil {
			t.Error(e)
			break
		}
	}
	group.Wait()
	raw, e := os.ReadFile(filepath.Join(path, hash))
	if e != nil || !bytes.Equal(raw, data) {
		t.Fatalf("published data: %v", e)
	}
}

func TestPrivateLocalShardSweepBudget(t *testing.T) {
	f, b := newPrivateTestFS(t, t.TempDir(), false)
	g, e := newLocalReclaimer(f)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Unix(500, 0)
	create := func(part string) string {
		p := filepath.Join(b.Root, "chunks", chunk.HashAlgorithm, part, "ab")
		if e := os.MkdirAll(p, 0700); e != nil {
			t.Fatal(e)
		}
		return p
	}
	last := create("ff")
	for range 63 {
		if e = g.pruneIdleShards(t.Context(), now); e != nil {
			t.Fatal(e)
		}
	}
	if _, e = os.Stat(last); e != nil || g.nextShard != 252 {
		t.Fatal("unbounded first sweep")
	}
	if e = g.pruneIdleShards(t.Context(), now); e != nil {
		t.Fatal(e)
	}
	if _, e = os.Stat(last); !errors.Is(e, os.ErrNotExist) || g.shardSweeps.Load() != 1 {
		t.Fatal("missed final shard")
	}
	first := create("00")
	if e = g.pruneIdleShards(t.Context(), now.Add(time.Hour)); e != nil || g.nextShard != 0 {
		t.Fatal("rescanned clean volume")
	}
	g.removed.Add(1)
	if e = g.pruneIdleShards(t.Context(), now.Add(time.Minute)); e != nil || g.nextShard != 0 {
		t.Fatal("ignored cooldown")
	}
	if e = g.pruneIdleShards(t.Context(), now.Add(11*time.Minute)); e != nil {
		t.Fatal(e)
	}
	if _, e = os.Stat(first); !errors.Is(e, os.ErrNotExist) {
		t.Fatalf("missed empty shard: %v", e)
	}
}
