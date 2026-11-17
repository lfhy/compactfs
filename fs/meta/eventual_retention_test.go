package meta

import (
	"context"
	"errors"
	"testing"
)

func TestEventualOutboxRetentionAndBackpressure(t *testing.T) {
	ctx := context.Background()
	base := &homeTestMemory{MemoryEngine: NewMemoryEngine()}
	home, err := NewHomeWriter(ctx, base, HomeConfig{Domain: "ns", HomeIncarnation: "home", HomeEpoch: "1", MaxPendingBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	defer home.Close()
	outbox, err := NewOutbox(base, "ns")
	if err != nil {
		t.Fatal(err)
	}
	var events []MutationEvent
	for {
		commit, err := home.Mutate(ctx, func(tx Tx) error {
			return tx.Put([]byte("objects"), []byte("key"), []byte("bounded-payload"))
		})
		if errors.Is(err, ErrMutationBackpressure) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, commit.Event)
		if len(events) > 100 {
			t.Fatal("outbox limit did not stop writes")
		}
	}
	if len(events) == 0 {
		t.Fatal("fixture could not commit even one event")
	}
	state, err := outbox.State(ctx)
	if err != nil || state.Head != uint64(len(events)) || state.Bytes > 2048 {
		t.Fatalf("state=%+v err=%v", state, err)
	}
	last := events[len(events)-1]
	if err := outbox.Ack(ctx, "a", last.Sequence, last.Hash); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.Prune(ctx, last.Sequence, []string{"a", "b"}, 4096); !errors.Is(err, ErrMutationEventOrder) {
		t.Fatalf("pruned before b caught up: %v", err)
	}
	if err := outbox.Ack(ctx, "b", last.Sequence, last.Hash); err != nil {
		t.Fatal(err)
	}
	pruned, err := outbox.Prune(ctx, last.Sequence, []string{"a", "b"}, 1)
	if err != nil || pruned != 1 {
		t.Fatalf("bounded prune=%d err=%v", pruned, err)
	}
	if _, err := outbox.Read(ctx, 0, 10); !errors.Is(err, ErrMutationSnapshot) {
		t.Fatalf("lagging replica did not require snapshot: %v", err)
	}
	for pruned < last.Sequence {
		pruned, err = outbox.Prune(ctx, last.Sequence, []string{"a", "b"}, 1)
		if err != nil {
			t.Fatal(err)
		}
	}
	state, err = outbox.State(ctx)
	if err != nil || state.Bytes != 0 || state.TrimmedThrough != last.Sequence {
		t.Fatalf("pruned state=%+v err=%v", state, err)
	}
	commit, err := home.Mutate(ctx, func(tx Tx) error { return tx.Put([]byte("objects"), []byte("key"), []byte("resumed")) })
	if err != nil || commit.Event.Sequence != last.Sequence+1 {
		t.Fatalf("resume=%+v err=%v", commit, err)
	}
}

func TestMutationEventRejectsMalformedPayloadAndIdentity(t *testing.T) {
	for _, domain := range []string{"bad\nnamespace", string([]byte{0xff})} {
		if _, err := NewMutationEvent(domain, 1, []byte(`{"version":5,"operations":[]}`)); err == nil {
			t.Fatalf("accepted malformed identity %q", domain)
		}
	}
	if _, err := NewMutationEvent("ns", 1, []byte("garbage")); err == nil {
		t.Fatal("accepted malformed payload")
	}
	payload := []byte(`{"version":5,"operations":[{"bucket":"cmVwbGljYV9vdXRib3hfdjE=","key":"a2V5","value":"eA=="}]}`)
	if _, err := NewMutationEvent("ns", 1, payload); err == nil {
		t.Fatal("accepted internal bucket mutation")
	}
}
