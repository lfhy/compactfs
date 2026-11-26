package data

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
)

func TestInventoryBatcherCommitsSingletonWithoutLinger(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.db")
	server := newInventoryTestServer(t, mustLocalBackend(t), path, time.Minute, time.Second)
	// A singleton has nothing to group. Keep the window long so reintroducing
	// the unconditional linger is immediately visible rather than timing-noise.
	server.inventoryBatcher.batchWindow = 5 * time.Second
	before := inventoryTransactionID(t, server)
	started := time.Now()
	if _, err := server.recordInventory(context.Background(), Descriptor{ObjectID: "singleton", RawSize: 1, EncodedSize: 1}, time.Now().UTC(), true); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("singleton inventory commit waited for batching window: %s", elapsed)
	}
	if delta := inventoryTransactionID(t, server) - before; delta != 1 {
		t.Fatalf("singleton inventory update performed %d commits, want 1", delta)
	}
}

func TestInventoryBatcherGroupsConcurrentCatalogCommits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.db")
	server := newInventoryTestServer(t, mustLocalBackend(t), path, time.Minute, time.Second)
	// Preload the whole batch before the worker starts. This makes the grouping
	// assertion independent of goroutine scheduling while exercising the same
	// collect/commit path as concurrent requests. A later submission after a
	// singleton has been admitted intentionally starts a new batch.
	b := &inventoryBatcher{
		db:            server.inventory,
		protectionTTL: time.Minute,
		queue:         make(chan *inventoryUpdate, inventoryBatchQueueSize),
		stop:          make(chan struct{}),
		done:          make(chan struct{}),
		batchWindow:   25 * time.Millisecond,
	}
	const count = 16
	before := inventoryTransactionID(t, server)
	updates := make([]*inventoryUpdate, count)
	for i := 0; i < count; i++ {
		updates[i] = &inventoryUpdate{
			d:         Descriptor{ObjectID: "batch-object-" + string(rune('a'+i)), RawSize: 1, EncodedSize: 1},
			durableAt: time.Now().UTC(),
			renew:     true,
			done:      make(chan inventoryResult, 1),
		}
		b.queue <- updates[i]
	}
	go b.updateLoop()
	for _, update := range updates {
		if result := <-update.done; result.err != nil {
			t.Fatal(result.err)
		}
	}
	close(b.stop)
	<-b.done
	if delta := inventoryTransactionID(t, server) - before; delta != 1 {
		t.Fatalf("queued catalog updates performed %d bbolt write commits, want 1", delta)
	}
}

func TestInventoryBatcherSeparatesSingletonThenQueuedUpdate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.db")
	server := newInventoryTestServer(t, mustLocalBackend(t), path, time.Minute, time.Second)
	server.inventoryBatcher.batchWindow = 5 * time.Second
	before := inventoryTransactionID(t, server)
	started := time.Now()
	if _, err := server.recordInventory(context.Background(), Descriptor{ObjectID: "first-singleton", RawSize: 1, EncodedSize: 1}, time.Now().UTC(), true); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("singleton inventory commit waited for batching window: %s", elapsed)
	}
	if delta := inventoryTransactionID(t, server) - before; delta != 1 {
		t.Fatalf("singleton inventory update performed %d commits, want 1", delta)
	}
	// A request arriving after the singleton has left the queue forms the next
	// batch; it must not be silently folded into an already committed update.
	if _, err := server.recordInventory(context.Background(), Descriptor{ObjectID: "second-batch", RawSize: 1, EncodedSize: 1}, time.Now().UTC(), true); err != nil {
		t.Fatal(err)
	}
	if delta := inventoryTransactionID(t, server) - before; delta != 2 {
		t.Fatalf("later inventory update performed %d total commits, want 2", delta)
	}
}

func mustLocalBackend(t *testing.T) *backend.Local {
	t.Helper()
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return local
}
