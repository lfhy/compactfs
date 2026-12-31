package core

import (
	"bytes"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// 模拟重启时 bbolt 已持久化无名文件，但旧进程没有交回最后的句柄。
// 同名新文件复用第一块，孤儿独有的第二块才允许回收。
func TestPrivateLocalReclaimRestartDetachedInode(t *testing.T) {
	for _, mode := range []string{"off", "enabled"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			ctx := t.Context()
			before, local := newPrivateTestFS(t, root, true)
			create := func(name string) *File {
				t.Helper()
				f, err := before.CreateFile(ctx, 1, name, 0600)
				if err != nil {
					t.Fatal(err)
				}
				return f
			}
			shared := bytes.Repeat([]byte{0xa3}, 4096)
			retired := bytes.Repeat([]byte{0x42}, 4096)
			detached := create("replace")
			writePrivateBlock(t, detached, append(bytes.Clone(shared), retired...))
			if err := before.Unlink(ctx, 1, "replace", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			current := create("replace")
			writePrivateBlock(t, current, shared)
			if err := current.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := before.SyncMetadata(ctx); err != nil {
				t.Fatal(err)
			}
			if got := before.namespace.OrphanInodes(); len(got) != 1 || got[0] != detached.Inode() {
				t.Fatalf("detached %v", got)
			}
			readPrivateBlock(t, detached, append(bytes.Clone(shared), retired...))
			if err := before.Close(); err != nil {
				t.Fatal(err)
			}
			key, _ := chunk.Key(chunk.Hash(retired))
			if _, err := local.Stat(ctx, key); err != nil {
				t.Fatalf("retired before ownership ended: %v", err)
			}
			// 无历史凭据的独立对象不能因为开启普通回收而被枚举删除。
			unrelated := []byte("external")
			unknown, _ := chunk.Key(chunk.Hash(unrelated))
			if err := local.PutImmutable(ctx, unknown, bytes.NewReader(unrelated), int64(len(unrelated))); err != nil {
				t.Fatal(err)
			}
			next, _ := newPrivateTestFS(t, root, mode == "enabled")
			if len(next.namespace.OrphanInodes()) != 0 {
				t.Fatal("reopen retained an unowned inode")
			}
			if err := next.Close(); err != nil {
				t.Fatal(err)
			}
			_, err := local.Stat(ctx, key)
			if mode == "enabled" {
				if !errors.Is(err, backend.ErrNotFound) || next.LocalReclaimStats().Removed != 1 {
					t.Fatalf("unreachable chunk after recovery: %v, stats=%+v", err, next.LocalReclaimStats())
				}
			} else if err != nil {
				t.Fatalf("reclaim disabled: %v", err)
			}
			if _, err = local.Stat(ctx, unknown); err != nil {
				t.Fatal(err)
			}
			final, _ := newPrivateTestFS(t, root, false)
			got, err := final.OpenFile(ctx, 1, "replace")
			if err != nil {
				t.Fatal(err)
			}
			readPrivateBlock(t, got, shared)
			if err := got.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
