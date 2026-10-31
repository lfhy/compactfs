package metadata

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestCompactRenameFailureKeepsActiveLogUsable(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.log")
	engine, err := OpenLog(path, LogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if err := engine.Update(ctx, func(tx Tx) error { return tx.Put([]byte("bucket"), []byte("key"), []byte("before")) }); err != nil {
		t.Fatal(err)
	}
	// A directory at the destination makes atomic replacement fail. The
	// already-open log must stay usable, without publishing a closed fd.
	saved := path + ".saved"
	if err := os.Rename(path, saved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := engine.Compact(ctx); err == nil {
		t.Fatal("compaction replaced a directory")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(saved, path); err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, func(tx Tx) error { return tx.Put([]byte("bucket"), []byte("key"), []byte("after")) }); err != nil {
		t.Fatalf("active log was closed after failed rename: %v", err)
	}
	if err := engine.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if err := engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	engine, err = OpenLog(path, LogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if err := engine.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte("bucket"), []byte("key"))
		if err != nil {
			return err
		}
		if string(value) != "after" {
			t.Fatalf("compacted value: %q", value)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
