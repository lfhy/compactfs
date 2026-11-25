package data

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
)

func TestInventoryBatcherGroupsConcurrentCatalogCommits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.db")
	server := newInventoryTestServer(t, mustLocalBackend(t), path, time.Minute, time.Second)
	server.inventoryBatcher.batchWindow = 25 * time.Millisecond
	const count = 16
	start := make(chan struct{})
	errs := make(chan error, count)
	var wg sync.WaitGroup
	before := inventoryTransactionID(t, server)
	for i := 0; i < count; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := server.recordInventory(context.Background(), Descriptor{ObjectID: "batch-object-" + string(rune('a'+i)), RawSize: 1, EncodedSize: 1}, time.Now().UTC(), true)
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	after := inventoryTransactionID(t, server)
	if delta := after - before; delta != 1 {
		t.Fatalf("concurrent catalog updates performed %d bbolt write commits, want 1", delta)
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
