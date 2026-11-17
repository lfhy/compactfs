package meta

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

func TestHomeWriterCommitsMetadataAndOutboxAtomically(t *testing.T) {
	ctx := context.Background()
	engine := &homeTestMemory{MemoryEngine: NewMemoryEngine()}
	home, err := NewHomeWriter(ctx, engine, HomeConfig{Domain: "namespace", HomeIncarnation: "home-1", HomeEpoch: "epoch-1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	if _, err := NewHomeWriter(ctx, engine, HomeConfig{Domain: "namespace", HomeIncarnation: "home-1", HomeEpoch: "epoch-1"}); !errors.Is(err, ErrHomeOwner) {
		t.Fatalf("duplicate home owner accepted: %v", err)
	}
	commit, err := home.Mutate(ctx, func(tx Tx) error {
		return tx.Put([]byte("entries"), []byte("inode"), []byte("value"))
	})
	if err != nil || !commit.LocalApplied || !commit.LocalDurable || commit.Event.Sequence != 1 {
		t.Fatalf("home commit=%+v err=%v", commit, err)
	}
	if commit.Event.HomeIncarnation != "home-1" || commit.Event.HomeEpoch != "epoch-1" {
		t.Fatalf("event home identity=%+v", commit.Event)
	}
	outbox, err := NewOutbox(engine, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	events, err := outbox.Read(ctx, 0, 10)
	if err != nil || len(events) != 1 || events[0].Hash != commit.Event.Hash {
		t.Fatalf("outbox=%+v err=%v", events, err)
	}
	if err := engine.View(ctx, func(view ReadTx) error {
		value, err := view.Get([]byte("entries"), []byte("inode"))
		if err != nil || string(value) != "value" {
			t.Fatalf("metadata value=%q err=%v", value, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestHomeWriterSerializesAndRecoversIdentity(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata")
	engine, err := Open(Options{Path: path, Engine: EngineNative, SyncPolicy: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	home, err := NewHomeWriter(ctx, engine, HomeConfig{Domain: "namespace", HomeIncarnation: "home-1", HomeEpoch: "epoch-1"})
	if err != nil {
		t.Fatal(err)
	}
	const writes = 32
	var group sync.WaitGroup
	errs := make(chan error, writes)
	for i := 0; i < writes; i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			_, err := home.Mutate(ctx, func(tx Tx) error {
				return tx.Put([]byte("entries"), []byte{byte(i + 1)}, []byte("value"))
			})
			errs <- err
		}(i)
	}
	group.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := home.Sequence(); got != writes {
		t.Fatalf("home sequence %d, want %d", got, writes)
	}
	if err := home.Close(); err != nil {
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
	recovered, err := NewHomeWriter(ctx, engine, HomeConfig{Domain: "namespace", HomeIncarnation: "home-1", HomeEpoch: "epoch-1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := NewHomeWriter(ctx, engine, HomeConfig{Domain: "namespace", HomeIncarnation: "home-2", HomeEpoch: "epoch-2"}); !errors.Is(err, ErrHomeEpoch) {
		t.Fatalf("foreign home accepted: %v", err)
	}
}

func TestHomeWriterRejectsReservedMutationBuckets(t *testing.T) {
	ctx := context.Background()
	home, err := NewHomeWriter(ctx, &homeTestMemory{MemoryEngine: NewMemoryEngine()}, HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "epoch"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	for _, bucket := range []string{mutationOutboxBucket, mutationOutboxStateBucket, mutationReplicaBucket, mutationAckBucket, mutationAppliedBucket, homeSequenceBucket, mutationSnapshotBucket, mutationSnapshotOfferBucket, string(replicatedMarkerBucket)} {
		if _, err := home.Mutate(ctx, func(tx Tx) error {
			return tx.Put([]byte(bucket), []byte("bad"), []byte("bad"))
		}); !errors.Is(err, ErrHomeWriter) {
			t.Fatalf("reserved bucket %q accepted: %v", bucket, err)
		}
	}
	if home.Sequence() != 0 {
		t.Fatal("rejected reserved mutations advanced Home sequence")
	}
}

// Test-only barrier records when the in-memory transaction is synchronously
// visible. Production Home construction requires a persistent engine's Syncer.
type homeTestMemory struct{ *MemoryEngine }

func (*homeTestMemory) Sync(ctx context.Context) error { return ctx.Err() }
