package core

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// 基于独占目录、真实 bbolt 元数据和真实不可变对象，避免把内存去重命中当作可恢复性。
func newPrivateTestFS(t *testing.T, root string, enabled bool) (*FileSystem, *backend.Local) {
	t.Helper()
	local, err := backend.NewLocal(filepath.Join(root, "objects"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Config{Chunks: &chunk.Store{Backend: local, Codec: codec.Raw{}}, Read: &ReadConfig{Workers: 1}},
		option.WithMetadata(meta.Options{Path: filepath.Join(root, "metadata.db"), Engine: meta.EngineBolt}),
		option.WithChunkSize(4096), option.WithSyncBackend(true), option.WithoutMetadataBackup(), option.WithPrivateLocalReclaim(enabled))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	return f, local
}

func writePrivateBlock(t *testing.T, f *File, raw []byte) {
	t.Helper()
	n, err := f.WriteAt(t.Context(), raw, 0)
	if err != nil || n != len(raw) {
		t.Fatalf("write = %d, %v", n, err)
	}
	if err = f.Sync(t.Context(), true); err != nil {
		t.Fatal(err)
	}
}

func readPrivateBlock(t *testing.T, f *File, raw []byte) {
	t.Helper()
	got := make([]byte, len(raw))
	n, err := f.ReadAt(t.Context(), got, 0)
	if err != nil || n != len(raw) || !bytes.Equal(got, raw) {
		t.Fatalf("read = %d, %v, equal=%v", n, err, bytes.Equal(got, raw))
	}
}

// 同一内容有两个 inode。关闭最后一个无名句柄之前，不能删掉它唯一的物理块。
func TestPrivateLocalReclaimOwnership(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	f, local := newPrivateTestFS(t, root, true)
	first, e := f.CreateFile(ctx, 1, "a", 0)
	if e != nil {
		t.Fatal(e)
	}
	second, e := f.CreateFile(ctx, 1, "b", 0)
	if e != nil {
		t.Fatal(e)
	}
	a := bytes.Repeat([]byte("a"), 4096)
	b := bytes.Repeat([]byte("b"), 4096)
	writePrivateBlock(t, first, a)
	writePrivateBlock(t, second, a)
	key, e := chunk.Key(chunk.Hash(a))
	if e != nil {
		t.Fatal(e)
	}
	writePrivateBlock(t, first, b)
	if e = f.Unlink(ctx, 1, "b", meta.UnlinkAny); e != nil {
		t.Fatal(e)
	}
	if e = f.SyncMetadata(ctx); e != nil {
		t.Fatal(e)
	}
	wait := func(want func(LocalReclaimStats) bool) {
		t.Helper()
		until := time.Now().Add(12 * time.Second)
		for time.Now().Before(until) {
			if want(f.LocalReclaimStats()) {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("unexpected reclaim stats: %+v", f.LocalReclaimStats())
	}
	wait(func(s LocalReclaimStats) bool { return s.Batches > 0 })
	if _, e = local.Stat(ctx, key); e != nil {
		t.Fatal(e)
	}
	readPrivateBlock(t, second, a)
	if e = second.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if e = f.SyncMetadata(ctx); e != nil {
		t.Fatal(e)
	}
	wait(func(s LocalReclaimStats) bool { return s.Removed > 0 })
	if _, e = local.Stat(ctx, key); !errors.Is(e, backend.ErrNotFound) {
		t.Fatalf("stale data: %v", e)
	}
	readPrivateBlock(t, first, b)
	if e = first.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	reopened, _ := newPrivateTestFS(t, root, false)
	file, e := reopened.OpenFile(ctx, 1, "a")
	if e != nil {
		t.Fatal(e)
	}
	readPrivateBlock(t, file, b)
	if e = file.Close(ctx); e != nil {
		t.Fatal(e)
	}
}

// 默认仍保留旧块，显式开启的私有模式不改变既有卷的默认行为。
func TestPrivateLocalReclaimDefaultOff(t *testing.T) {
	root := t.TempDir()
	fs, local := newPrivateTestFS(t, root, false)
	file, e := fs.CreateFile(context.Background(), 1, "data", 0)
	if e != nil {
		t.Fatal(e)
	}
	a := []byte("old")
	writePrivateBlock(t, file, a)
	writePrivateBlock(t, file, []byte("new"))
	if e = file.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e = fs.Close(); e != nil {
		t.Fatal(e)
	}
	key, e := chunk.Key(chunk.Hash(a))
	if e != nil {
		t.Fatal(e)
	}
	if _, e := os.Stat(filepath.Join(local.Root, key)); e != nil {
		t.Fatal(e)
	}
}
