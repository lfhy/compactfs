package meta

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
)

func TestMutationEventOutboxAppendReadAckAndApply(t *testing.T) {
	ctx := context.Background()
	source := NewMemoryEngine()
	target := NewMemoryEngine()
	outbox, err := NewOutbox(source, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	payload, err := PrepareReplication(ctx, source, func(tx Tx) error {
		return tx.Put([]byte("entries"), []byte("inode"), []byte("value"))
	})
	if err != nil {
		t.Fatal(err)
	}
	event, err := NewMutationEvent("namespace", 1, payload)
	if err != nil {
		t.Fatal(err)
	}
	if got := EventID("namespace", 1); got != event.ID {
		t.Fatalf("event id %q != %q", got, event.ID)
	}
	if err := outbox.Enqueue(ctx, event); err != nil {
		t.Fatal(err)
	}
	if err := outbox.Enqueue(ctx, event); err != nil {
		t.Fatalf("idempotent enqueue: %v", err)
	}
	got, err := outbox.Read(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []MutationEvent{event}) {
		t.Fatalf("read events %#v, want %#v", got, []MutationEvent{event})
	}
	if err := ApplyMutationEvent(ctx, target, event); err != nil {
		t.Fatal(err)
	}
	conflicting := event
	conflicting.Payload = []byte(`{"version":5,"operations":[{"bucket":"ZW50cmllcw==","key":"aW5vZGU=","value":"b3RoZXI="}]}`)
	conflicting.Hash = mutationPayloadHash(conflicting.Payload)
	if err := ApplyMutationEvent(ctx, target, conflicting); !errors.Is(err, ErrMutationEventConflict) {
		t.Fatalf("conflicting applied event err %v", err)
	}
	if err := ApplyMutationEvent(ctx, target, event); err != nil {
		t.Fatalf("idempotent apply: %v", err)
	}
	if err := target.View(ctx, func(view ReadTx) error {
		value, err := view.Get([]byte("entries"), []byte("inode"))
		if err != nil || string(value) != "value" {
			t.Fatalf("target value %q, err %v", value, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := outbox.Ack(ctx, "replica-a", event.Sequence, event.Hash); err != nil {
		t.Fatal(err)
	}
	if cursor, err := outbox.AckCursor(ctx, "replica-a"); err != nil || cursor != event.Sequence {
		t.Fatalf("ack cursor %d, err %v", cursor, err)
	}
	// Acknowledging one replica must not remove the event needed by another.
	if got, err = outbox.Read(ctx, 0, 10); err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(got, []MutationEvent{event}) {
		t.Fatalf("event disappeared after one replica ack: %#v", got)
	}
	if err := outbox.Ack(ctx, "replica-b", event.Sequence, event.Hash); err != nil {
		t.Fatal(err)
	}
	if cursor, err := outbox.AckCursor(ctx, "replica-b"); err != nil || cursor != event.Sequence {
		t.Fatalf("second ack cursor %d, err %v", cursor, err)
	}
}

func TestMutationEventOutboxAtomicPutAndConflict(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	payload := []byte(`{"version":5,"operations":[]}`)
	event, err := NewMutationEvent("namespace", 7, payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		if err := tx.Put([]byte("entries"), []byte("before"), []byte("yes")); err != nil {
			return err
		}
		if err := PutMutationEvent(tx, event); err != nil {
			return err
		}
		return errors.New("rollback")
	}); err == nil {
		t.Fatal("transaction unexpectedly committed")
	}
	outbox, err := NewOutbox(engine, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	got, err := outbox.Read(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("rolled back event remains: %#v", got)
	}
	if err := outbox.Enqueue(ctx, event); err != nil {
		t.Fatal(err)
	}
	conflict := event
	conflict.Payload = []byte(`{"version":5,"operations":[{"bucket":"YQ==","key":"Yg==","value":"Yw=="}]}`)
	conflict.Hash = mutationPayloadHash(conflict.Payload)
	if err := outbox.Enqueue(ctx, conflict); !errors.Is(err, ErrMutationEventConflict) {
		t.Fatalf("conflicting enqueue err %v", err)
	}
}

func TestMutationEventValidationAndOrderedRead(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	outbox, err := NewOutbox(engine, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	for _, seq := range []uint64{1, 3} {
		event, err := NewMutationEvent("namespace", seq, []byte(`{"version":5,"operations":[]}`))
		if err != nil {
			t.Fatal(err)
		}
		if err := outbox.Enqueue(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := outbox.Read(ctx, 0, 10); !errors.Is(err, ErrMutationEventOrder) {
		t.Fatalf("gap read err %v", err)
	}
	if _, err := outbox.Read(ctx, 1, 10); err == nil {
		t.Fatal("read after gap unexpectedly succeeded")
	}
	bad, err := NewMutationEvent("namespace", 4, []byte(`{"version":5,"operations":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	bad.Hash = "00000000000000000000000000000000"
	if err := bad.Validate(); !errors.Is(err, ErrMutationEvent) {
		t.Fatalf("bad hash validation err %v", err)
	}
	if err := outbox.Ack(ctx, "replica-a", 1, "00000000000000000000000000000000"); !errors.Is(err, ErrMutationEventConflict) {
		t.Fatalf("wrong ack hash err %v", err)
	}
}

func TestMutationEventIdentityIncludesHomeEpoch(t *testing.T) {
	payload := []byte(`{"version":5,"operations":[]}`)
	a, err := NewHomeMutationEvent("namespace", "incarnation", "epoch-a", 1, payload)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewHomeMutationEvent("namespace", "incarnation", "epoch-b", 1, payload)
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == b.ID {
		t.Fatalf("home epochs share event identity: %q", a.ID)
	}
}

func TestMutationEventOutboxSurvivesNativeReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata")
	engine, err := Open(Options{Path: path, Engine: EngineNative, SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"version":5,"operations":[]}`)
	event, err := NewMutationEvent("namespace", 1, payload)
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := NewOutbox(engine, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	if err := outbox.Enqueue(ctx, event); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	engine, err = Open(Options{Path: path, Engine: EngineNative, SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	outbox, err = NewOutbox(engine, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	got, err := outbox.Read(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []MutationEvent{event}) {
		t.Fatalf("reopened events %#v, want %#v", got, []MutationEvent{event})
	}
}
