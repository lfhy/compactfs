package meta

import (
	"context"
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"
)

func TestBoltAllocatorBatchPreservesReadYourWrites(t *testing.T) {
	ctx := context.Background()
	engine, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	var initial [8]byte
	binary.BigEndian.PutUint64(initial[:], 2)
	if err := engine.Update(ctx, func(tx Tx) error {
		if err := tx.Put([]byte(stateBucket), []byte(stateNextIno), initial[:]); err != nil {
			return err
		}
		value, err := tx.Get([]byte(stateBucket), []byte(stateNextIno))
		if err != nil {
			return err
		}
		if got := binary.BigEndian.Uint64(value); got != 2 {
			t.Fatalf("initial allocator value = %d, want 2", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for next := uint64(3); next <= 32; next++ {
		next := next
		if err := engine.UpdateAsync(ctx, func(tx Tx) error {
			if err := putNextInode(tx, next); err != nil {
				return err
			}
			value, err := tx.Get([]byte(stateBucket), []byte(stateNextIno))
			if err != nil {
				return err
			}
			if got := binary.BigEndian.Uint64(value); got != next {
				return errors.New("allocator read did not observe the pending high-water mark")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte(stateBucket), []byte(stateNextIno))
		if err != nil {
			return err
		}
		if got := binary.BigEndian.Uint64(value); got != 32 {
			t.Fatalf("persisted allocator value = %d, want 32", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
