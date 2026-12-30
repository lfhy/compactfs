package core

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// 手动驱动同一套扫描逻辑，确定性地停在同步之前，避免依赖磁盘或调度延迟。
func privateManual(t *testing.T) (*FileSystem, *localReclaimer, *File) {
	t.Helper()
	f, _ := newPrivateTestFS(t, t.TempDir(), true)
	g := f.reclaim
	if e := g.close(); e != nil {
		t.Fatal(e)
	}
	a, e := f.CreateFile(t.Context(), 1, "entry", 0)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if e := a.Close(context.Background()); e != nil {
			t.Error(e)
		}
	})
	return f, g, a
}

func awaitPrivateScan(t *testing.T, g *localReclaimer) {
	t.Helper()
	until := time.Now().Add(4 * time.Second)
	for !g.scanning.Load() && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if !g.scanning.Load() {
		t.Fatal("scan did not start")
	}
}

func TestPrivateLocalReclaimBarrierAndQueue(t *testing.T) {
	_, g, f := privateManual(t)
	one := bytes.Repeat([]byte{0x15}, 4096)
	writePrivateBlock(t, f, one)
	writePrivateBlock(t, f, []byte("current"))
	key, _ := chunk.Key(chunk.Hash(one))
	barrier := g.syncMetadata
	failed := errors.New("metadata sync failure")
	g.syncMetadata = func(context.Context) error { return failed }
	if err := g.collect(t.Context()); !errors.Is(err, failed) {
		t.Fatalf("sync error: %v", err)
	}
	if _, e := g.local.Stat(t.Context(), key); e != nil {
		t.Fatalf("lost old object after failed sync: %v", e)
	}
	g.syncMetadata = barrier
	refs := make([]chunk.Ref, cap(g.hints)+13)
	for i := range refs {
		refs[i] = chunk.Ref{Hash: chunk.Hash(one)}
	}
	g.retire(refs)
	if g.dropped.Load() != 13 {
		t.Fatalf("dropped = %d", g.dropped.Load())
	}
	for len(g.hints) > 0 {
		if e := g.collect(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
	if g.removed.Load() != 1 || g.bytes.Load() != 4096 {
		t.Fatalf("duplicate deletion: %d/%d", g.removed.Load(), g.bytes.Load())
	}
}

// 读者已取得旧引用但尚未打开对象文件。只阻塞一次真实后端读，后续写入照常前进。
type delayedPrivateObject struct {
	*backend.Local
	hash           string
	seen           atomic.Bool
	entered, allow chan struct{}
}

func (b *delayedPrivateObject) pause(ctx context.Context, k string) error {
	if k != b.hash || !b.seen.CompareAndSwap(false, true) {
		return nil
	}
	close(b.entered)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.allow:
		return nil
	}
}
func (b *delayedPrivateObject) Get(ctx context.Context, k string) (io.ReadCloser, error) {
	if e := b.pause(ctx, k); e != nil {
		return nil, e
	}
	return b.Local.Get(ctx, k)
}
func (b *delayedPrivateObject) OpenFile(ctx context.Context, k string) (*os.File, error) {
	if e := b.pause(ctx, k); e != nil {
		return nil, e
	}
	return b.Local.OpenFile(ctx, k)
}
func TestPrivateLocalReclaimDelayedReader(t *testing.T) {
	f, g, a := privateManual(t)
	before := bytes.Repeat([]byte{1}, 4096)
	after := bytes.Repeat([]byte{2}, 4096)
	writePrivateBlock(t, a, before)
	key, _ := chunk.Key(chunk.Hash(before))
	delayed := &delayedPrivateObject{Local: g.local, hash: key, entered: make(chan struct{}), allow: make(chan struct{})}
	f.chunks.Backend = delayed
	var resume sync.Once
	release := func() { resume.Do(func() { close(delayed.allow) }) }
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	got := make([]byte, len(before))
	read := make(chan error, 1)
	go func() { _, e := a.ReadAt(ctx, got, 0); read <- e }()
	select {
	case <-delayed.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// 跨块写会立即提交第一个整块，Sync 则要等旧读释放同一 inode 的操作锁。
	// 等到实际的替换提示入队再启动本轮扫描，不能先调用同步阻塞住测试。
	b, e := f.OpenFile(ctx, 1, "entry")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = b.WriteAt(ctx, append(after, 0xaa), 0); e != nil {
		t.Fatal(e)
	}
	for len(g.hints) == 0 {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	collected := make(chan error, 1)
	go func() { collected <- g.collect(ctx) }()
	awaitPrivateScan(t, g)
	if _, e = g.local.Stat(ctx, key); e != nil {
		t.Fatalf("reader lost its object: %v", e)
	}
	release()
	if e = <-read; e != nil || !bytes.Equal(got, before) {
		t.Fatalf("read: %v", e)
	}
	if e = <-collected; e != nil {
		t.Fatal(e)
	}
	if _, e = g.local.Stat(ctx, key); !errors.Is(e, backend.ErrNotFound) {
		t.Fatalf("old object still present: %v", e)
	}
	if e = b.Sync(ctx, true); e != nil {
		t.Fatal(e)
	}
	readPrivateBlock(t, a, after)
	if e = b.Close(ctx); e != nil {
		t.Fatal(e)
	}
}

// 在本轮已经排除所有活引用后，通过另一文件重新引用旧块。扫描不能删除复活的键。
func TestPrivateLocalReclaimRepublish(t *testing.T) {
	f, g, a := privateManual(t)
	old := bytes.Repeat([]byte{9}, 4096)
	writePrivateBlock(t, a, old)
	writePrivateBlock(t, a, bytes.Repeat([]byte{4}, 4096))
	b, e := f.CreateFile(t.Context(), 1, "other", 0)
	if e != nil {
		t.Fatal(e)
	}
	barrier := g.syncMetadata
	paused, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	resume := func() { once.Do(func() { close(release) }) }
	defer resume()
	g.syncMetadata = func(ctx context.Context) error {
		if e := barrier(ctx); e != nil {
			return e
		}
		close(paused)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- g.collect(ctx) }()
	select {
	case <-paused:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	writePrivateBlock(t, b, old)
	resume()
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	if g.removed.Load() != 0 {
		t.Fatal("deleted a republished object")
	}
	readPrivateBlock(t, b, old)
	if e = b.Close(ctx); e != nil {
		t.Fatal(e)
	}
}

func TestPrivateLocalReclaimTruncate(t *testing.T) {
	_, g, f := privateManual(t)
	original := append(bytes.Repeat([]byte{0x23}, 4096), bytes.Repeat([]byte{0x44}, 4096)...)
	writePrivateBlock(t, f, original)
	if e := f.Truncate(t.Context(), 128); e != nil {
		t.Fatal(e)
	}
	if e := g.collect(t.Context()); e != nil {
		t.Fatal(e)
	}
	if g.removed.Load() != 2 {
		t.Fatalf("retired chunks %d", g.removed.Load())
	}
	readPrivateBlock(t, f, original[:128])
}

// 未提供独占根、存在外部保留根或没有后端同步时必须在启动维护前失败。
func TestPrivateLocalReclaimRestrictions(t *testing.T) {
	for _, name := range []string{"memory", "foreign", "history", "sync", "metadata", "backup"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			local, e := backend.NewLocal(filepath.Join(root, "objects"))
			if e != nil {
				t.Fatal(e)
			}
			cfg := Config{PrivateLocalReclaim: true, SyncBackend: true, Metadata: &meta.Options{Path: filepath.Join(root, "meta.db"), Engine: meta.EngineBolt}, Chunks: &chunk.Store{Backend: local, Codec: codec.Raw{}}}
			switch name {
			case "memory":
				cfg.Chunks.Backend = backend.NewMemory()
			case "foreign":
				if e = os.WriteFile(filepath.Join(local.Root, "external.meta"), []byte("keep"), 0600); e != nil {
					t.Fatal(e)
				}
			case "history":
				cfg.History = &option.HistoryConfig{}
			case "sync":
				cfg.SyncBackend = false
			case "metadata":
				cfg.Metadata.Engine = meta.EnginePebble
			case "backup":
				cfg.MetadataBackup = &MetadataBackupConfig{}
			}
			f, e := New(cfg)
			if e == nil {
				_ = f.Close()
				t.Fatal("unsafe setup accepted")
			}
		})
	}
}

// 当前进程关闭历史功能，也不能授权回收前一进程仍保留的版本。
func TestPrivateLocalReclaimRejectsExistingHistory(t *testing.T) {
	root := t.TempDir()
	open := func(history, reclaim bool) (*FileSystem, error) {
		local, e := backend.NewLocal(filepath.Join(root, "objects"))
		if e != nil {
			return nil, e
		}
		cfg := Config{Chunks: &chunk.Store{Backend: local, Codec: codec.Raw{}}, Metadata: &meta.Options{Path: filepath.Join(root, "meta.db"), Engine: meta.EngineBolt}, ChunkSize: 4096, SyncBackend: true, PrivateLocalReclaim: reclaim}
		if history {
			cfg.History = &option.HistoryConfig{}
		}
		return New(cfg)
	}
	f, e := open(true, false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := f.CreateFile(t.Context(), 1, "keep", 0)
	if e != nil {
		t.Fatal(e)
	}
	writePrivateBlock(t, c, []byte("one"))
	writePrivateBlock(t, c, []byte("two"))
	if e = c.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	if bad, e := open(false, true); e == nil {
		_ = bad.Close()
		t.Fatal("accepted existing history")
	}
	again, e := open(true, false)
	if e != nil {
		t.Fatal(e)
	}
	defer again.Close()
	count := 0
	if e = again.namespace.Store().WalkHistory(t.Context(), func(v meta.HistoryVersion) error { count++; return nil }); e != nil || count == 0 {
		t.Fatalf("versions=%d, err=%v", count, e)
	}
	c, e = again.OpenFile(t.Context(), 1, "keep")
	if e != nil {
		t.Fatal(e)
	}
	readPrivateBlock(t, c, []byte("two"))
	if e = c.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
}

// 轮换相同的少量内容，让跨文件去重和后台扫描反复交错。每次同步之后都由另一个句柄检查。
func TestPrivateLocalReclaimConcurrentReuse(t *testing.T) {
	root := t.TempDir()
	f, _ := newPrivateTestFS(t, root, true)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	const workers = 6
	var wg sync.WaitGroup
	failures := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			name := string(rune('a' + id))
			w, e := f.CreateFile(ctx, 1, name, 0)
			if e != nil {
				failures <- e
				return
			}
			r, e := f.OpenFile(ctx, 1, name)
			if e != nil {
				failures <- e
				return
			}
			for j := 0; j < 42; j++ {
				want := bytes.Repeat([]byte{byte((id+j)%9 + 1)}, 4096)
				if _, e = w.WriteAt(ctx, want, 0); e == nil {
					e = w.Sync(ctx, true)
				}
				if e != nil {
					failures <- e
					return
				}
				got := make([]byte, len(want))
				if _, e = r.ReadAt(ctx, got, 0); e != nil || !bytes.Equal(want, got) {
					failures <- errors.Join(errors.New("concurrent reuse mismatch"), e)
					return
				}
				if j%10 == 0 {
					time.Sleep(125 * time.Millisecond)
				}
			}
			if e = errors.Join(w.Close(ctx), r.Close(ctx)); e != nil {
				failures <- e
			}
		}(i)
	}
	wg.Wait()
	close(failures)
	for e := range failures {
		t.Error(e)
	}
	if got := f.LocalReclaimStats(); got.Batches == 0 || got.Failures != 0 || got.Dropped != 0 {
		t.Fatalf("maintenance stats: %+v", got)
	}
	if e := f.Close(); e != nil {
		t.Fatal(e)
	}
	reopened, _ := newPrivateTestFS(t, root, false)
	for i := 0; i < workers; i++ {
		file, e := reopened.OpenFile(ctx, 1, string(rune('a'+i)))
		if e != nil {
			t.Fatal(e)
		}
		readPrivateBlock(t, file, bytes.Repeat([]byte{byte((i+41)%9 + 1)}, 4096))
		if e = file.Close(ctx); e != nil {
			t.Fatal(e)
		}
	}
}
