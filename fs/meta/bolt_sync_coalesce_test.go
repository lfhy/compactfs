package meta

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

// An acknowledged write still issues its own file sync. What this test pins is
// the opposite direction: a boundary with no commit since the previous
// successful sync must not spend another fdatasync, and a failed sync must be
// retried rather than hidden by the sequence shortcut.
func TestBoltSyncSkipsRedundantFileSyncAndRetriesFailure(t *testing.T) {
	ctx := context.Background()
	engine, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	syncs := 0
	engine.fileSync = func() error {
		syncs++
		return nil
	}
	sync := func(want int) {
		t.Helper()
		if err := engine.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if syncs != want {
			t.Fatalf("file sync calls = %d, want %d", syncs, want)
		}
	}
	// The very first boundary covers bbolt's own open-time metadata.
	sync(1)
	// No commit since that sync: a second boundary has nothing to persist.
	sync(1)
	put := func() {
		t.Helper()
		if err := engine.Update(ctx, func(tx Tx) error {
			return tx.Put([]byte("test"), []byte("key"), []byte("value"))
		}); err != nil {
			t.Fatal(err)
		}
	}
	put()
	sync(2)
	sync(2)
	// An asynchronous commit followed by a non-syncing barrier stays pending
	// for the next durability boundary, which must issue exactly one sync.
	if err := engine.UpdateAsync(ctx, func(tx Tx) error {
		return tx.Put([]byte("test"), []byte("async"), []byte("value"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	sync(3)
	failure := errors.New("file sync failed")
	engine.fileSync = func() error {
		syncs++
		return failure
	}
	put()
	if err := engine.Sync(ctx); !errors.Is(err, failure) {
		t.Fatalf("failed sync error = %v, want %v", err, failure)
	}
	engine.fileSync = func() error {
		syncs++
		return nil
	}
	// The failed boundary did not advance the durable sequence, so the retry
	// must really sync again.
	sync(syncs + 1)
}
