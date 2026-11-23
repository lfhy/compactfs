package meta

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

var errReplicationDurability = errors.New("injected replicated metadata sync failure")

// The replication durability fakes are branch oracles: their Sync callbacks
// read the committed batch through a real engine View before returning. They
// do not provide physical fsync; fs/replica's weighted Bolt test verifies the
// end-to-end durability ordering.
type replicationDurabilityEngine struct {
	*MemoryEngine
	syncs atomic.Int32
	fail  atomic.Bool
	check func(ReadTx) error
}

func (e *replicationDurabilityEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	if e.check != nil {
		if err := e.MemoryEngine.View(ctx, e.check); err != nil {
			return fmt.Errorf("replicated state before Sync: %w", err)
		}
	}
	if e.fail.Load() {
		return errReplicationDurability
	}
	return ctx.Err()
}

// replicationInterleavingEngine advances the persisted marker from an Update
// before delegating to the replicated callback. This deterministically exercises
// the in-transaction current>=seq branch, which is distinct from Apply's initial
// read of the replay marker.
type replicationInterleavingEngine struct {
	*MemoryEngine
	syncs    atomic.Int32
	injected atomic.Bool
	check    func(ReadTx) error
}

func (e *replicationInterleavingEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	if e.check != nil {
		if err := e.MemoryEngine.View(ctx, e.check); err != nil {
			return fmt.Errorf("replicated state before Sync: %w", err)
		}
	}
	return ctx.Err()
}

func (e *replicationInterleavingEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if e.injected.CompareAndSwap(false, true) {
		return e.MemoryEngine.Update(ctx, func(tx Tx) error {
			var marker [8]byte
			binary.BigEndian.PutUint64(marker[:], 7)
			if err := tx.Put(replicatedMarkerBucket, []byte("namespace"), marker[:]); err != nil {
				return err
			}
			return fn(tx)
		})
	}
	return e.MemoryEngine.Update(ctx, fn)
}

func replicationStateCheck(seq uint64, wantValue []byte) func(ReadTx) error {
	return func(tx ReadTx) error {
		marker, err := replicatedSequence(tx, "namespace")
		if err != nil {
			return err
		}
		if marker != seq {
			return fmt.Errorf("replay marker=%d want=%d", marker, seq)
		}
		value, err := tx.Get([]byte("durability"), []byte("key"))
		if wantValue == nil {
			if !errors.Is(err, ErrNotFound) {
				return fmt.Errorf("unexpected batch target before Sync: value=%q err=%v", value, err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("read batch target before Sync: %w", err)
		}
		if string(value) != string(wantValue) {
			return fmt.Errorf("batch target=%q want=%q", value, wantValue)
		}
		return nil
	}
}

func replicationDurabilityPayload(t *testing.T, engine Engine) []byte {
	t.Helper()
	payload, err := PrepareReplication(t.Context(), engine, func(tx Tx) error {
		return tx.Put([]byte("durability"), []byte("key"), []byte("value"))
	})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestApplyReplicationSyncsSuccessAndIdempotentReplay(t *testing.T) {
	ctx := t.Context()
	engine := &replicationDurabilityEngine{MemoryEngine: NewMemoryEngine(), check: replicationStateCheck(7, []byte("value"))}
	payload := replicationDurabilityPayload(t, engine)
	if err := ApplyReplication(ctx, engine, "namespace", 7, payload); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != 1 {
		t.Fatalf("successful apply syncs=%d want=1", got)
	}
	// The replay branch intentionally avoids decoding or rewriting the batch,
	// but it must not avoid the native durability barrier.
	if err := ApplyReplication(ctx, engine, "namespace", 7, []byte("not JSON")); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != 2 {
		t.Fatalf("idempotent replay syncs=%d want=2", got)
	}
	if err := ApplyReplication(ctx, engine, "namespace", 6, []byte("older invalid payload")); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != 3 {
		t.Fatalf("older replay syncs=%d want=3", got)
	}
	sequence, err := ReadReplicatedSequence(ctx, engine, "namespace")
	if err != nil || sequence != 7 {
		t.Fatalf("replay advanced marker=%d err=%v", sequence, err)
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte("durability"), []byte("key"))
		if err != nil {
			return err
		}
		if string(value) != "value" {
			t.Fatalf("idempotent replay changed value=%q", value)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestApplyReplicationInTransactionReplayStillSyncs(t *testing.T) {
	ctx := t.Context()
	engine := &replicationInterleavingEngine{MemoryEngine: NewMemoryEngine(), check: replicationStateCheck(7, nil)}
	payload := replicationDurabilityPayload(t, engine)
	if err := ApplyReplication(ctx, engine, "namespace", 7, payload); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != 1 {
		t.Fatalf("in-transaction idempotent replay syncs=%d want=1", got)
	}
	sequence, err := ReadReplicatedSequence(ctx, engine, "namespace")
	if err != nil || sequence != 7 {
		t.Fatalf("interleaved marker=%d err=%v", sequence, err)
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		_, err := tx.Get([]byte("durability"), []byte("key"))
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("in-transaction replay wrote pending edits: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestApplyReplicationSyncFailureRequiresSuccessfulRetry(t *testing.T) {
	ctx := t.Context()
	engine := &replicationDurabilityEngine{MemoryEngine: NewMemoryEngine(), check: replicationStateCheck(9, []byte("value"))}
	payload := replicationDurabilityPayload(t, engine)
	engine.fail.Store(true)
	for attempt := 1; attempt <= 2; attempt++ {
		if err := ApplyReplication(ctx, engine, "namespace", 9, payload); !errors.Is(err, errReplicationDurability) {
			t.Fatalf("attempt %d error=%v want injected sync failure", attempt, err)
		}
	}
	if got := engine.syncs.Load(); got != 2 {
		t.Fatalf("failed applies sync attempts=%d want=2", got)
	}
	// The native marker and edits are visible after the base transaction, but a
	// failed Sync is not durable success. Retrying the same sequence must take
	// the idempotent branch and establish a fresh native Sync.
	if err := ApplyReplication(ctx, engine, "namespace", 9, payload); !errors.Is(err, errReplicationDurability) {
		t.Fatalf("retry before Sync recovery error=%v", err)
	}
	if got := engine.syncs.Load(); got != 3 {
		t.Fatalf("unrecovered retry did not sync: attempts=%d", got)
	}
	engine.fail.Store(false)
	if err := ApplyReplication(ctx, engine, "namespace", 9, payload); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != 4 {
		t.Fatalf("recovered retry syncs=%d want=4", got)
	}
	sequence, err := ReadReplicatedSequence(ctx, engine, "namespace")
	if err != nil || sequence != 9 {
		t.Fatalf("marker=%d err=%v after retry", sequence, err)
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte("durability"), []byte("key"))
		if err != nil {
			return err
		}
		if string(value) != "value" {
			t.Fatalf("retry changed applied value=%q", value)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
