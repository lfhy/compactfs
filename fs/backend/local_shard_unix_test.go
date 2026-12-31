//go:build linux || darwin

package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// 真实运行目录删除。只允许对规范叶目录使用目录专用删除操作，缓存后重新创建仍须完整发布。
func TestLocalPruneEmptyShardLeaves(t *testing.T) {
	root := t.TempDir()
	ctx := t.Context()
	b, e := NewLocal(root)
	if e != nil {
		t.Fatal(e)
	}
	const parent = "chunks/xxh3-128/ab"
	full := filepath.Join(root, parent)
	if n, e := b.PruneEmptyShardLeaves(ctx, parent); n != 0 || e != nil {
		t.Fatalf("missing parent %d %v", n, e)
	}
	const key = parent + "/01/sample"
	if e = b.PutImmutable(ctx, key, bytes.NewReader([]byte("original")), 8); e != nil {
		t.Fatal(e)
	}
	if e = b.Delete(ctx, key); e != nil {
		t.Fatal(e)
	}
	for i := 2; i <= 251; i++ {
		if e = os.Mkdir(filepath.Join(full, fmt.Sprintf("%02x", i)), 0700); e != nil {
			t.Fatal(e)
		}
	}
	if e = os.WriteFile(filepath.Join(full, "02", "kept"), []byte("payload"), 0600); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(full, "fc"), []byte("ordinary"), 0600); e != nil {
		t.Fatal(e)
	}
	other := t.TempDir()
	if e = os.Symlink(other, filepath.Join(full, "fd")); e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"A_", "abc", "temporary", "gh", ".keep"} {
		if e = os.Mkdir(filepath.Join(full, name), 0700); e != nil {
			t.Fatal(e)
		}
	}
	for _, bad := range []string{"", "chunks/other/ab", "chunks/xxh3-128/AB", "chunks/../ab", parent + "/01", "/chunks/xxh3-128/ab"} {
		if _, e = b.PruneEmptyShardLeaves(ctx, bad); e == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if n, e := b.PruneEmptyShardLeaves(canceled, parent); n != 0 || !errors.Is(e, context.Canceled) {
		t.Fatalf("cancel: %d %v", n, e)
	}
	n, e := b.PruneEmptyShardLeaves(ctx, parent)
	if e != nil || n != 250 {
		t.Fatalf("sweep %d %v", n, e)
	}
	if _, ok := b.directories.Load(filepath.Join(full, "01")); ok {
		t.Fatal("old directory generation retained")
	}
	if _, ok := b.directorySyncs.Load(filepath.Join(full, "01")); ok {
		t.Fatal("old sync batch retained")
	}
	for _, name := range []string{"fc", "fd", "02/kept", "A_", "abc", "temporary", "gh", ".keep"} {
		if _, e = os.Lstat(filepath.Join(full, name)); e != nil {
			t.Fatalf("removed unrelated entry %q: %v", name, e)
		}
	}
	if e = b.PutImmutable(ctx, key, bytes.NewReader([]byte("rebuilt")), 7); e != nil {
		t.Fatal(e)
	}
	if body, e := os.ReadFile(filepath.Join(root, key)); e != nil || string(body) != "rebuilt" {
		t.Fatalf("republish: %v", e)
	}
	if n, e := b.PruneEmptyShardLeaves(ctx, parent); e != nil || n != 0 {
		t.Fatalf("idempotence: %d %v", n, e)
	}
}

// 上层目录不能通过符号链接借用另一个分片，即使目标也位于同一个后端内。
func TestLocalPruneShardParentIdentity(t *testing.T) {
	root := t.TempDir()
	b, e := NewLocal(root)
	if e != nil {
		t.Fatal(e)
	}
	p := filepath.Join(root, "chunks", "xxh3-128")
	if e = os.MkdirAll(filepath.Join(p, "00", "01"), 0700); e != nil {
		t.Fatal(e)
	}
	if e = os.Symlink("00", filepath.Join(p, "aa")); e != nil {
		t.Fatal(e)
	}
	if n, e := b.PruneEmptyShardLeaves(t.Context(), "chunks/xxh3-128/aa"); e == nil || n != 0 {
		t.Fatalf("unexpected alias: %d %v", n, e)
	}
	if _, e = os.Stat(filepath.Join(p, "00", "01")); e != nil {
		t.Fatal(e)
	}
}

// 不区分大小写的卷上，按小写路径查询也可能命中非规范目录。不得删除其中的空叶。
func TestLocalPruneShardCaseAlias(t *testing.T) {
	for _, parts := range [][]string{{"CHUNKS", "xxh3-128", "ab"}, {"chunks", "XXH3-128", "ab"}, {"chunks", "xxh3-128", "AB"}} {
		root := t.TempDir()
		b, err := NewLocal(root)
		if err != nil {
			t.Fatal(err)
		}
		leaf := filepath.Join(root, parts[0], parts[1], parts[2], "01")
		if err = os.MkdirAll(leaf, 0700); err != nil {
			t.Fatal(err)
		}
		if n, err := b.PruneEmptyShardLeaves(t.Context(), "chunks/xxh3-128/ab"); n != 0 || err != nil {
			t.Errorf("noncanonical directory %v: removed=%d err=%v", parts, n, err)
		}
		if _, err = os.Stat(leaf); err != nil {
			t.Errorf("lost unowned empty directory %v: %v", parts, err)
		}
	}
}
