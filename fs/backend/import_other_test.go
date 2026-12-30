//go:build !linux

package backend

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// 源路径变为指向同一文件的链接时，单靠 inode 相同无法区分路径类型。
// 拒绝路径导入后不应占用目标名称，调用方仍能用普通文件完成不可覆盖发布。
func TestLocalImportChangedPathKeepsDestinationFree(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	original := importSource(t, root, []byte("value"))
	objects, e := NewLocal(filepath.Join(root, "objects"))
	if e != nil {
		t.Fatal(e)
	}
	stable := filepath.Join(root, "saved")
	if e = os.Rename(original.Name(), stable); e != nil {
		t.Fatal(e)
	}
	if e = objects.ImportFile(ctx, "key", original, 5); !errors.Is(e, ErrNotSupported) {
		t.Fatalf("detached source: %v", e)
	}
	if e = os.Symlink(stable, original.Name()); e != nil {
		t.Fatal(e)
	}
	if e = objects.ImportFile(ctx, "key", original, 5); !errors.Is(e, ErrNotSupported) {
		t.Fatalf("renamed source: %v", e)
	}
	if _, e = objects.Stat(ctx, "key"); !errors.Is(e, ErrNotFound) {
		t.Fatalf("unexpected publication: %v", e)
	}
	plain, e := os.Open(stable)
	if e != nil {
		t.Fatal(e)
	}
	defer plain.Close()
	if e = objects.ImportFile(ctx, "key", plain, 5); e != nil {
		t.Fatalf("plain import: %v", e)
	}
	if e = objects.ImportFile(ctx, "key", plain, 5); !errors.Is(e, ErrExists) {
		t.Fatalf("duplicate: %v", e)
	}
}
