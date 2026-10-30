package metadata

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/chunk"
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

func TestLogBatchRecoveryDoesNotPublishPartialTransaction(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "metadata.log")
	engine, err := OpenLog(path, LogOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(context.Background(), func(tx Tx) error {
		if err := tx.Put([]byte("files"), []byte("one"), []byte("1")); err != nil {
			return err
		}
		return tx.Put([]byte("files"), []byte("two"), []byte("2"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() < 2 {
		t.Fatal("metadata batch is unexpectedly small")
	}
	if err := os.Truncate(path, info.Size()-1); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenLog(path, LogOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.View(context.Background(), func(view ReadTx) error {
		if _, err := view.Get([]byte("files"), []byte("one")); !errors.Is(err, ErrNotFound) {
			return errors.New("partial metadata transaction was published")
		}
		if _, err := view.Get([]byte("files"), []byte("two")); !errors.Is(err, ErrNotFound) {
			return errors.New("partial metadata transaction was published")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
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
	snapshot.Entries[2] = Entry{
		Inode: 2, Parent: 1, Name: "file", Kind: KindFile, Mode: 0o644, Size: 3,
		Chunks: []chunk.Ref{{Hash: "a", RawSize: 2, StoredSize: 1, Codec: "gzip"}},
	}
	snapshot.NextInode = 3
	if err := store.Save(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	got, err := store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.Entries[2].Name != "file" || got.Entries[2].Size != 3 || len(got.Entries[2].Chunks) != 1 {
		t.Fatalf("unexpected metadata: %+v", got.Entries[2])
	}
}

func TestEngineStoreChunkRefsAreIndependentRecords(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	store, err := NewStore(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	entry := Entry{
		Inode: 2, Parent: 1, Name: "file", Kind: KindFile, Mode: 0o644, Size: 6,
		Chunks: []chunk.Ref{
			{Hash: "a", RawSize: 4, StoredSize: 2, Codec: "gzip"},
			{Hash: "b", RawSize: 2, StoredSize: 1, Codec: "gzip"},
		},
	}
	if err := store.Apply(ctx, []Entry{entry}, nil, 3); err != nil {
		t.Fatal(err)
	}
	if err := engine.View(ctx, func(view ReadTx) error {
		node, err := view.Get([]byte(entriesBucket), inodeKey(2))
		if err != nil {
			return err
		}
		decoded, err := decodeEntry(node)
		if err != nil {
			return err
		}
		if len(decoded.Chunks) != 0 {
			t.Fatalf("node record still contains chunk list: %+v", decoded.Chunks)
		}
		count := 0
		return view.ForEach([]byte(chunksBucket), inodeKey(2), func(_, _ []byte) error {
			count++
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Entries[2].Chunks) != 2 || loaded.Entries[2].Chunks[1].Hash != "b" {
		t.Fatalf("chunk records were not reconstructed: %+v", loaded.Entries[2].Chunks)
	}

	entry.Chunks = entry.Chunks[:1]
	entry.Size = 4
	if err := store.Apply(ctx, []Entry{entry}, nil, 0); err != nil {
		t.Fatal(err)
	}
	loaded, err = store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Entries[2].Chunks) != 1 || loaded.Entries[2].Chunks[0].Hash != "a" {
		t.Fatalf("stale chunk record was not removed: %+v", loaded.Entries[2].Chunks)
	}
}

func TestTransactionOverlayAndRollback(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name  string
		open  func(t *testing.T) Engine
		close func(t *testing.T, engine Engine)
	}{
		{name: "memory", open: func(*testing.T) Engine { return NewMemoryEngine() }},
		{name: "log", open: func(t *testing.T) Engine {
			engine, err := OpenLog(filepath.Join(t.TempDir(), "metadata.log"), LogOptions{SyncPolicy: SyncAlways})
			if err != nil {
				t.Fatal(err)
			}
			return engine
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			engine := test.open(t)
			defer engine.Close()
			if err := engine.Update(ctx, func(tx Tx) error {
				if err := tx.Put([]byte("files"), []byte("old"), []byte("old-value")); err != nil {
					return err
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := engine.Update(ctx, func(tx Tx) error {
				if err := tx.Put([]byte("files"), []byte("new"), []byte("new-value")); err != nil {
					return err
				}
				if err := tx.Delete([]byte("files"), []byte("old")); err != nil {
					return err
				}
				var keys []string
				if err := tx.ForEach([]byte("files"), nil, func(key, _ []byte) error {
					keys = append(keys, string(key))
					return nil
				}); err != nil {
					return err
				}
				if len(keys) != 1 || keys[0] != "new" {
					t.Fatalf("transaction view is stale: %v", keys)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			rollbackErr := errors.New("rollback")
			if err := engine.Update(ctx, func(tx Tx) error {
				if err := tx.Put([]byte("files"), []byte("discarded"), []byte("value")); err != nil {
					return err
				}
				return rollbackErr
			}); !errors.Is(err, rollbackErr) {
				t.Fatalf("unexpected rollback error: %v", err)
			}
			if err := engine.View(ctx, func(view ReadTx) error {
				if _, err := view.Get([]byte("files"), []byte("discarded")); !errors.Is(err, ErrNotFound) {
					return errors.New("failed transaction was committed")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNamespaceRenameUpdatesDirectoryIndex(t *testing.T) {
	ctx := context.Background()
	namespace, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	left, err := namespace.Create(ctx, 1, "left", KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	right, err := namespace.Create(ctx, 1, "right", KindDirectory, 0o755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	file, err := namespace.Create(ctx, left.Inode, "file", KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := namespace.Rename(ctx, file.Inode, right.Inode, "renamed"); err != nil {
		t.Fatal(err)
	}
	if _, err := namespace.Lookup(left.Inode, "file"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old directory entry still exists: %v", err)
	}
	moved, err := namespace.Lookup(right.Inode, "renamed")
	if err != nil || moved.Inode != file.Inode {
		t.Fatalf("new directory entry is missing: %+v, %v", moved, err)
	}
}
