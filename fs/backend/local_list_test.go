package backend

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLocalListHidesStagingFiles(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Put(ctx, "objects/committed", strings.NewReader("committed"), 9); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{".compactfs-put-123", ".compactfs-import-456"} {
		path := filepath.Join(root, "objects", name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	objects, err := b.List(ctx, "objects/")
	if err != nil {
		t.Fatal(err)
	}
	if len(objects) != 1 || objects[0].Key != "objects/committed" {
		t.Fatalf("List exposed staging files: %+v", objects)
	}
}
