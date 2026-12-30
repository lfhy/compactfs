package core

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

// 日志滚动和 MANIFEST 写入常发生在关库期间。不要等定时器再关闭，直接核对最后的退休提示。
func TestPrivateLocalReclaimGracefulClose(t *testing.T) {
	root := t.TempDir()
	f, store := newPrivateTestFS(t, root, true)
	file, err := f.CreateFile(t.Context(), 1, "log", 0)
	if err != nil {
		t.Fatal(err)
	}
	old := bytes.Repeat([]byte("entry-a"), 64)
	latest := bytes.Repeat([]byte("entry-b"), 64)
	writePrivateBlock(t, file, old)
	writePrivateBlock(t, file, latest)
	if err = file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	key, err := chunk.Key(chunk.Hash(old))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Stat(t.Context(), key); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("retired tail after close: %v, stats=%+v", err, f.LocalReclaimStats())
	}
	reopened, _ := newPrivateTestFS(t, root, false)
	kept, err := reopened.OpenFile(t.Context(), 1, "log")
	if err != nil {
		t.Fatal(err)
	}
	readPrivateBlock(t, kept, latest)
	if err = kept.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// 卡住一个读代次，关闭必须能取消维护并保留旧数据。使用独立扫描器，文件系统自身仍可正常关闭。
func TestPrivateLocalReclaimCloseDeadline(t *testing.T) {
	fs, local := newPrivateTestFS(t, t.TempDir(), false)
	ctx := t.Context()
	file, err := fs.CreateFile(ctx, 1, "deadline", 0)
	if err != nil {
		t.Fatal(err)
	}
	old := []byte("keep_until_clear")
	writePrivateBlock(t, file, old)
	writePrivateBlock(t, file, bytes.Repeat([]byte{1}, 32))
	if err = file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	g, err := newLocalReclaimer(fs)
	if err != nil {
		t.Fatal(err)
	}
	active := g.enter()
	defer g.leave(active)
	g.retire([]chunk.Ref{{Hash: chunk.Hash(old)}})
	g.start()
	if err = g.finishWithin(20 * time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("closing did not time out: %v", err)
	}
	if err = g.close(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost close error: %v", err)
	}
	key, _ := chunk.Key(chunk.Hash(old))
	if _, err = local.Stat(ctx, key); err != nil {
		t.Fatal(err)
	}
}
