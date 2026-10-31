package cache

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestReopenAccountsForColdObjectsAndIgnoresRawWriteback(t *testing.T) {
	root := t.TempDir()
	c, err := New(root, 16)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := c.Put(ctx, "a", []byte("aaaaaaaa")); err != nil {
		t.Fatal(err)
	}
	if err := c.Put(ctx, "b", []byte("bbbbbbbb")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "writeback"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "writeback", "dirty"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err = New(root, 8)
	if err != nil {
		t.Fatal(err)
	}
	if c.bytes != 8 || len(c.items) != 1 {
		t.Fatalf("cold capacity not enforced: %d %d", c.bytes, len(c.items))
	}
	if err := c.Put(ctx, "c", []byte("cccccccc")); err != nil {
		t.Fatal(err)
	}
	data, ok, err := c.Get(ctx, "c")
	if err != nil || !ok || string(data) != "cccccccc" {
		t.Fatalf("new cached object: %q %v %v", data, ok, err)
	}
	if err := c.Remove("c"); err != nil {
		t.Fatal(err)
	}
	if c.bytes != 0 || len(c.items) != 0 {
		t.Fatal("remove failed to update rebuilt index")
	}
	if data, err := os.ReadFile(filepath.Join(root, "writeback", "dirty")); err != nil || string(data) != "keep" {
		t.Fatal("encoded cache touched raw writeback")
	}
}
