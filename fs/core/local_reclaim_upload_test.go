package core

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

// 只控制实际上传的返回时机。旧任务已经写出不可变对象，尚未取得元数据提交权，
// 新一笔完整覆盖先更新活动槽位，旧任务从未进入命名空间。
func TestPrivateLocalReclaimSupersededUpload(t *testing.T) {
	for _, variant := range []string{"stale", "shared", "same", "disabled"} {
		t.Run(variant, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			root := t.TempDir()
			fs, objects := newPrivateTestFS(t, root, variant != "disabled")
			old := bytes.Repeat([]byte{0x13}, 4096)
			if variant == "shared" {
				f, err := fs.CreateFile(ctx, 1, "retained", 0600)
				if err != nil {
					t.Fatal(err)
				}
				writePrivateBlock(t, f, old)
				if err = f.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			var armed atomic.Bool
			stored, unblock := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(unblock) })
			defer release()
			fs.chunks.Admission = func(context.Context) (func(), error) {
				if armed.CompareAndSwap(false, true) {
					return func() {
						close(stored)
						select {
						case <-unblock:
						case <-ctx.Done():
						}
					}, nil
				}
				return func() {}, nil
			}
			f, err := fs.CreateFile(ctx, 1, "current", 0600)
			if err != nil {
				t.Fatal(err)
			}
			put := func(data []byte) {
				t.Helper()
				if n, err := f.WriteAt(ctx, data, 0); err != nil || n != len(data) {
					t.Fatalf("write: %d %v", n, err)
				}
			}
			tail := bytes.Repeat([]byte{0x38}, 4096)
			put(append(bytes.Clone(old), tail...))
			select {
			case <-stored:
			case <-ctx.Done():
				t.Fatal("missing completed upload")
			}
			key, _ := chunk.Key(chunk.Hash(old))
			if _, err = objects.Stat(ctx, key); err != nil {
				t.Fatal(err)
			}
			current := bytes.Repeat([]byte{0xac}, 4096)
			if variant == "same" {
				current = old
			}
			want := append(bytes.Clone(current), tail...)
			put(want)
			release()
			if err = f.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			if err = f.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err = fs.Close(); err != nil {
				t.Fatal(err)
			}
			_, err = objects.Stat(ctx, key)
			if variant == "stale" {
				if !errors.Is(err, backend.ErrNotFound) || fs.LocalReclaimStats().Removed != 1 {
					t.Fatalf("unused upload: %v stats=%+v", err, fs.LocalReclaimStats())
				}
			} else if err != nil {
				t.Fatalf("unexpected removal: %v", err)
			}
			reopened, _ := newPrivateTestFS(t, root, false)
			read := func(name string, body []byte) {
				t.Helper()
				file, err := reopened.OpenFile(ctx, 1, name)
				if err != nil {
					t.Fatal(err)
				}
				readPrivateBlock(t, file, body)
				if err = file.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			read("current", want)
			if variant == "shared" {
				read("retained", old)
			}
		})
	}
}
