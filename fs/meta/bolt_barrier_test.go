package meta

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestBoltSynchronousUpdateEndsAsyncBatchWindow(t *testing.T) {
	e, err := OpenBolt(filepath.Join(t.TempDir(), "metadata"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	// The deliberately long window makes this an ordering test, not a fragile
	// assertion about NVMe latency or the machine's microsecond timer accuracy.
	e.batchWindow = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.UpdateAsync(ctx, func(tx Tx) error { return tx.Put([]byte("test"), []byte("async"), []byte("first")) }); err != nil {
		t.Fatal(err)
	}
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("test"), []byte("sync"), []byte("second")) }); err != nil {
		t.Fatal(err)
	}
	// A synchronous first request must also commit without waiting a window.
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("test"), []byte("sync"), []byte("third")) }); err != nil {
		t.Fatal(err)
	}
	if err := e.View(ctx, func(tx ReadTx) error {
		for _, key := range []string{"async", "sync"} {
			if _, err := tx.Get([]byte("test"), []byte(key)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
