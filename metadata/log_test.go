package metadata

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLogEngineRecoveryAndCompaction(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "metadata.log")
	engine, err := OpenLog(path, LogOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := engine.Update(ctx, func(tx Tx) error {
		if err := tx.Put([]byte("files"), []byte("1"), []byte("one")); err != nil {
			return err
		}
		return tx.Put([]byte("files"), []byte("2"), []byte("two"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Delete([]byte("files"), []byte("1"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenLog(path, LogOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.View(ctx, func(view ReadTx) error {
		if _, err := view.Get([]byte("files"), []byte("1")); !errors.Is(err, ErrNotFound) {
			return errors.New("deleted metadata key was recovered")
		}
		value, err := view.Get([]byte("files"), []byte("2"))
		if err != nil || string(value) != "two" {
			return errors.New("metadata key 2 was not recovered")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-reopened.CompactAsync(ctx); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() <= 0 {
		t.Fatal("compacted metadata log is empty")
	}
}

func TestEngineStoreBinaryRoundTrip(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	store, err := NewStore(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := NewSnapshot()
	snapshot.Entries[2] = Entry{Inode: 2, Parent: 1, Name: "file", Kind: KindFile, Mode: 0o644, Size: 3}
	snapshot.NextInode = 3
	if err := store.Save(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	got, err := store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.Entries[2].Name != "file" || got.Entries[2].Size != 3 {
		t.Fatalf("unexpected metadata: %+v", got.Entries[2])
	}
}
