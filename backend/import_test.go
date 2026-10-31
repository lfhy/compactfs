package backend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func importSource(t *testing.T, root string, data []byte) *os.File {
	t.Helper()
	name := filepath.Join(root, "raw")
	if err := os.WriteFile(name, data, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file
}

func TestLocalImportSurvivesCacheUnlinkAndNeverReplacesObject(t *testing.T) {
	root := t.TempDir()
	source := importSource(t, root, []byte("immutable raw content"))
	objects, err := NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := objects.ImportFile(ctx, "chunks/aa/key", source, 21); err != nil {
		t.Fatal(err)
	}
	original, _ := source.Stat()
	linked, err := os.Stat(filepath.Join(objects.Root, "chunks/aa/key"))
	if err != nil || !os.SameFile(original, linked) {
		t.Fatalf("import copied file data: %v", err)
	}
	if err := objects.ImportFile(ctx, "chunks/aa/key", source, 21); !errors.Is(err, ErrExists) {
		t.Fatalf("existing immutable object overwritten: %v", err)
	}
	if err := os.Remove(source.Name()); err != nil {
		t.Fatal(err)
	}
	r, err := objects.Get(ctx, "chunks/aa/key")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(data, []byte("immutable raw content")) {
		t.Fatalf("cache eviction invalidated backend object: %q %v", data, err)
	}
}

func TestLocalImportRejectsReplacedSourcePathBeforePublication(t *testing.T) {
	root := t.TempDir()
	source := importSource(t, root, []byte("original"))
	if err := os.Remove(source.Name()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source.Name(), []byte("replaced"), 0o600); err != nil {
		t.Fatal(err)
	}
	objects, err := NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.ImportFile(context.Background(), "key", source, 8); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("import accepted another inode: %v", err)
	}
	if _, err := objects.Stat(context.Background(), "key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("invalid import published an object: %v", err)
	}
}

func TestLocalImportDoesNotPublishCacheSymlinks(t *testing.T) {
	root := t.TempDir()
	source := importSource(t, root, []byte("content"))
	link := filepath.Join(root, "symlink")
	if err := os.Symlink(source.Name(), link); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(link)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	objects, err := NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.ImportFile(context.Background(), "key", file, 7); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("import published a cache symlink: %v", err)
	}
	if _, err := objects.Stat(context.Background(), "key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("symlink import left an object behind: %v", err)
	}
}
