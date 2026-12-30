package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// 真实 bbolt 和目录后端。禁用预读，后台预取的计数不会混入追加路径。
func appendTestVolume(t *testing.T, root string, size int) *FileSystem {
	t.Helper()
	local, e := backend.NewLocal(filepath.Join(root, "data"))
	if e != nil {
		t.Fatal(e)
	}
	fs, e := New(Config{Chunks: &chunk.Store{Backend: local, Codec: codec.Raw{}},
		Metadata:  &meta.Options{Path: filepath.Join(root, "meta.db"), Engine: meta.EngineBolt},
		ChunkSize: size, SyncBackend: true, Workers: 2, Read: &ReadConfig{CacheBytes: 2 << 20, Workers: 1}})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if err := fs.Close(); err != nil {
			t.Error(err)
		}
	})
	return fs
}

func appendSynced(t *testing.T, f *File, p []byte, off int) {
	t.Helper()
	if n, err := f.WriteAt(t.Context(), p, int64(off)); err != nil || n != len(p) {
		t.Fatalf("write %d: %d %v", off, n, err)
	}
	if err := f.Sync(t.Context(), true); err != nil {
		t.Fatal(err)
	}
}

func assertTailContents(t *testing.T, f *File, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	n, e := f.ReadAt(t.Context(), got, 0)
	if e != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("readback: %d, %v", n, e)
	}
}

func TestAppendTailSequentialReopen(t *testing.T) {
	root := t.TempDir()
	fs := appendTestVolume(t, root, 65536)
	ctx := t.Context()
	f, e := fs.CreateFile(ctx, 1, "log", 0)
	if e != nil {
		t.Fatal(e)
	}
	var want []byte
	for i := 0; i < 25; i++ {
		p := bytes.Repeat([]byte{byte(i + 1)}, 4096)
		appendSynced(t, f, p, len(want))
		want = append(want, p...)
	}
	// Linux 每个新块第一次使用 mmap，只允许从第二次更新形成的堆内副本开始复用。
	if gets := fs.chunks.Metrics().BackendGetOps; gets > 2 || fs.tail.Load() == nil {
		t.Fatalf("unexpected backend reads: %d", gets)
	}
	if e = f.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if fs.tail.Load() != nil {
		t.Fatal("closed handle retained")
	}
	if e = fs.Close(); e != nil {
		t.Fatal(e)
	}
	other := appendTestVolume(t, root, 65536)
	reopened, e := other.OpenFile(ctx, 1, "log")
	if e != nil {
		t.Fatal(e)
	}
	assertTailContents(t, reopened, want)
	if e = reopened.Close(ctx); e != nil {
		t.Fatal(e)
	}
}

// 只改变已同步后的内存副本。哈希不一致必须从真实对象恢复正确前缀。
func TestAppendTailHashAndTruncation(t *testing.T) {
	fs := appendTestVolume(t, t.TempDir(), 4096)
	ctx := t.Context()
	f, e := fs.CreateFile(ctx, 1, "prefix", 0)
	if e != nil {
		t.Fatal(e)
	}
	appendSynced(t, f, []byte("abc"), 0)
	appendSynced(t, f, []byte("def"), 3)
	item := fs.tail.Load()
	if item == nil {
		t.Fatal("no heap tail")
	}
	item.raw[1] ^= 1
	appendSynced(t, f, []byte("ghi"), 6)
	assertTailContents(t, f, []byte("abcdefghi"))
	if e = f.Truncate(ctx, 2); e != nil {
		t.Fatal(e)
	}
	appendSynced(t, f, []byte("xx"), 2)
	if e = f.Truncate(ctx, 8); e != nil {
		t.Fatal(e)
	}
	appendSynced(t, f, []byte("z"), 8)
	assertTailContents(t, f, []byte("abxx\x00\x00\x00\x00z"))
	if e = f.Close(ctx); e != nil {
		t.Fatal(e)
	}
}

// 模拟两个以上文件的日志交替同步。任何文件都不能取得另一个仍在使用的缓冲区。
func TestAppendTailConcurrentHandles(t *testing.T) {
	root := t.TempDir()
	fs := appendTestVolume(t, root, 16384)
	ctx := t.Context()
	var wg sync.WaitGroup
	const writers = 5
	results := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			f, e := fs.CreateFile(ctx, 1, fmt.Sprintf("log-%d", id), 0)
			if e != nil {
				results <- e
				return
			}
			for j := 0; j < 10; j++ {
				data := bytes.Repeat([]byte{byte(id + 1)}, 573)
				if _, e = f.WriteAt(ctx, data, int64(j*573)); e == nil {
					e = f.Sync(ctx, true)
				}
				if e != nil {
					break
				}
			}
			results <- errors.Join(e, f.Close(ctx))
		}(i)
	}
	wg.Wait()
	for i := 0; i < writers; i++ {
		if e := <-results; e != nil {
			t.Fatal(e)
		}
	}
	if e := fs.Close(); e != nil {
		t.Fatal(e)
	}
	next := appendTestVolume(t, root, 16384)
	for i := 0; i < writers; i++ {
		f, e := next.OpenFile(ctx, 1, fmt.Sprintf("log-%d", i))
		if e != nil {
			t.Fatal(e)
		}
		assertTailContents(t, f, bytes.Repeat([]byte{byte(i + 1)}, 5730))
		if err := f.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// 保持大块和取消语义。超大块不会因为最后一次写很小而常驻内存。
func TestAppendTailMemoryAndCancellation(t *testing.T) {
	ctx := t.Context()
	fs := appendTestVolume(t, t.TempDir(), 512<<10)
	f, e := fs.CreateFile(ctx, 1, "data", 0)
	if e != nil {
		t.Fatal(e)
	}
	appendSynced(t, f, []byte("before"), 0)
	appendSynced(t, f, []byte("-end"), 6)
	if fs.tail.Load() != nil {
		t.Fatal("oversized tail retained")
	}
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if _, e = f.WriteAt(cancelled, []byte("x"), 10); !errors.Is(e, context.Canceled) {
		t.Fatalf("cancellation %v", e)
	}
	assertTailContents(t, f, []byte("before-end"))
	if e = f.Close(ctx); e != nil {
		t.Fatal(e)
	}
}
