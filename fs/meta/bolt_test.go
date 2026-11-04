package meta

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestIdleBoltSyncAvoidsEmptyCommitAndPreservesFailure(t *testing.T) {
	ctx := context.Background()
	e, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("test"), []byte("key"), []byte("value")) }); err != nil {
		t.Fatal(err)
	}
	before := e.db.Stats().TxStats.Write
	for i := 0; i < 5; i++ {
		if err := e.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if after := e.db.Stats().TxStats.Write; after != before {
		t.Fatalf("idle Sync submitted empty transactions: %d -> %d", before, after)
	}
	failure := errors.New("async persistence failed")
	if err := e.UpdateAsync(ctx, func(Tx) error { return failure }); err != nil {
		t.Fatal(err)
	}
	if err := e.Barrier(ctx); !errors.Is(err, failure) {
		t.Fatal("did not observe failed update", err)
	}
	if err := e.Sync(ctx); !errors.Is(err, failure) {
		t.Fatal("idle Sync hid persistence failure", err)
	}
}

func TestBoltEngineTransactionsAndPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.db")
	engine, err := OpenBolt(path, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	err = engine.Update(context.Background(), func(tx Tx) error {
		if err := tx.Put([]byte("entries"), []byte("b"), []byte("second")); err != nil {
			return err
		}
		return tx.Put([]byte("entries"), []byte("a"), []byte("first"))
	})
	if err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("rollback")
	if err := engine.Update(context.Background(), func(tx Tx) error {
		if err := tx.Put([]byte("entries"), []byte("c"), []byte("third")); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatalf("Update error = %v, want rollback", err)
	}
	var keys []string
	if err := engine.View(context.Background(), func(tx ReadTx) error {
		return tx.ForEach([]byte("entries"), nil, func(key, _ []byte) error {
			keys = append(keys, string(key))
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
		t.Fatalf("keys = %v", keys)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenBolt(path, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.View(context.Background(), func(tx ReadTx) error {
		value, err := tx.Get([]byte("entries"), []byte("b"))
		if err != nil {
			return err
		}
		if string(value) != "second" {
			t.Fatalf("value = %q", value)
		}
		if _, err := tx.Get([]byte("entries"), []byte("c")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("rolled-back key survived: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBoltEnginePrefixAndMissingBucket(t *testing.T) {
	engine, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if err := engine.Update(context.Background(), func(tx Tx) error {
		for _, key := range []string{"01", "02", "10"} {
			if err := tx.Put([]byte("chunks"), []byte(key), []byte(key)); err != nil {
				return err
			}
		}
		return tx.Delete([]byte("missing"), []byte("key"))
	}); err != nil {
		t.Fatal(err)
	}
	var keys []string
	if err := engine.View(context.Background(), func(tx ReadTx) error {
		if err := tx.ForEach([]byte("absent"), nil, func(_, _ []byte) error { return nil }); err != nil {
			return err
		}
		return tx.ForEach([]byte("chunks"), []byte("0"), func(key, _ []byte) error {
			keys = append(keys, string(key))
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != "01" || keys[1] != "02" {
		t.Fatalf("prefix keys = %v", keys)
	}
}

func TestBoltEngineHonorsCanceledContext(t *testing.T) {
	engine, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := engine.Update(ctx, func(Tx) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("Update error = %v", err)
	}
	if err := engine.View(ctx, func(ReadTx) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("View error = %v", err)
	}
}

func TestBoltEngineCommitsAcceptedAsyncUpdateAfterCancellation(t *testing.T) {
	engine, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	committed := false
	engine.pending.Add(1) // this test directly injects an accepted update
	engine.commitUpdates([]*boltUpdate{{
		ctx:   ctx,
		async: true,
		fn: func(tx Tx) error {
			committed = true
			return tx.Put([]byte(entriesBucket), []byte("accepted"), []byte("value"))
		},
	}})
	if !committed {
		t.Fatal("accepted async update was dropped after caller cancellation")
	}
	if err := engine.View(context.Background(), func(tx ReadTx) error {
		value, err := tx.Get([]byte(entriesBucket), []byte("accepted"))
		if err != nil {
			return err
		}
		if string(value) != "value" {
			t.Fatalf("value = %q", value)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBoltEngineAsyncTruncationUsesAcceptedManifestCount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	engine, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	namespace, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := namespace.Create(ctx, 1, "file", KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 3; index++ {
		if _, err := namespace.UpdateFileChunk(ctx, entry.Inode, FileChunkUpdate{
			Size: int64(index + 1), Count: index + 1, Index: index,
			Ref: chunk.Ref{Hash: string(rune('a' + index)), RawSize: 1, StoredSize: 1, Codec: "raw"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	blocked := make(chan error, 1)
	go func() {
		blocked <- engine.Update(ctx, func(Tx) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	if _, err := namespace.UpdateFileChunk(ctx, entry.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1}); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-blocked; err != nil {
		t.Fatal(err)
	}
	if err := engine.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	remaining := 0
	if err := engine.View(ctx, func(tx ReadTx) error {
		return tx.ForEach([]byte(chunksBucket), inodeKey(entry.Inode), func(_, _ []byte) error {
			remaining++
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("truncation left %d chunk records", remaining)
	}
}

func TestBoltEngineAsyncUpdatesAndSyncBarrier(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.db")
	engine, err := OpenBolt(path, BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 1000; index++ {
		key := inodeKey(uint64(index + 1))
		if err := engine.UpdateAsync(context.Background(), func(tx Tx) error {
			return tx.Put([]byte(entriesBucket), key, []byte("value"))
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenBolt(path, BoltOptions{SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.View(context.Background(), func(tx ReadTx) error {
		count := 0
		if err := tx.ForEach([]byte(entriesBucket), nil, func(_, _ []byte) error {
			count++
			return nil
		}); err != nil {
			return err
		}
		if count != 1000 {
			t.Fatalf("persisted entries = %d", count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
