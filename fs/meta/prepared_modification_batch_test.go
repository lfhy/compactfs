package meta

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPrepareModificationBatchPublishesOneNativeCommand(t *testing.T) {
	ns, engine, first := newPreparedModificationFixture(t)
	second, err := ns.Create(t.Context(), 1, "second", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	preparer, err := ns.BeginPreparedModification(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := preparer.PrepareBatch(t.Context(), []ModificationBatchItem{
		{Inode: first.Inode, Change: func(entry *Entry) error { entry.Size = 11; return nil }},
		{Inode: second.Inode, Change: func(entry *Entry) error { entry.Size = 22; return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	if batch.Len() != 2 || len(batch.Payload()) == 0 || len(batch.Entries()) != 2 {
		t.Fatalf("batch len=%d payload=%d entries=%d", batch.Len(), len(batch.Payload()), len(batch.Entries()))
	}
	for _, inode := range []uint64{first.Inode, second.Inode} {
		entry, err := ns.Get(inode)
		if err != nil || entry.Size != 0 {
			t.Fatalf("inode %d published before exact Publish: %+v err=%v", inode, entry, err)
		}
	}
	const sequence = uint64(41)
	if err := batch.Bind(sequence); err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", sequence, batch.Payload()); err != nil {
		t.Fatal(err)
	}
	if err := batch.Publish(sequence); err != nil {
		t.Fatal(err)
	}
	for inode, want := range map[uint64]int64{first.Inode: 11, second.Inode: 22} {
		entry, err := ns.Get(inode)
		if err != nil || entry.Size != want {
			t.Fatalf("inode %d entry=%+v want size=%d err=%v", inode, entry, want, err)
		}
	}
	if err := batch.Publish(sequence); !errors.Is(err, ErrPreparedModificationConsumed) {
		t.Fatalf("second Publish error=%v", err)
	}
}

func TestPrepareModificationBatchFailureAndAbortReleaseReservation(t *testing.T) {
	ns, _, first := newPreparedModificationFixture(t)
	second, err := ns.Create(t.Context(), 1, "second", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	refusal := errors.New("batch refusal")
	preparer, err := ns.BeginPreparedModification(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if batch, err := preparer.PrepareBatch(t.Context(), []ModificationBatchItem{
		{Inode: first.Inode, Change: func(entry *Entry) error { entry.Size = 1; return nil }},
		{Inode: second.Inode, Change: func(*Entry) error { return refusal }},
	}); !errors.Is(err, refusal) || batch != nil {
		t.Fatalf("failed batch=%v err=%v", batch, err)
	}
	updated, err := ns.Modify(t.Context(), first.Inode, func(entry *Entry) error { entry.Size = 3; return nil })
	if err != nil || updated.Size != 3 {
		t.Fatalf("modify after failed batch=%+v err=%v", updated, err)
	}
	preparer, err = ns.BeginPreparedModification(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := preparer.PrepareBatch(t.Context(), []ModificationBatchItem{
		{Inode: second.Inode, Change: func(entry *Entry) error { entry.Size = 9; return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	batch.Abort()
	batch.Abort()
	updated, err = ns.Modify(t.Context(), second.Inode, func(entry *Entry) error { entry.Size = 5; return nil })
	if err != nil || updated.Size != 5 {
		t.Fatalf("modify after aborted batch=%+v err=%v", updated, err)
	}
}

func TestPrepareModificationBatchSequenceMismatchReleasesAndEntersRecovery(t *testing.T) {
	ns, engine, first := newPreparedModificationFixture(t)
	preparer, err := ns.BeginPreparedModification(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := preparer.PrepareBatch(t.Context(), []ModificationBatchItem{
		{Inode: first.Inode, Change: func(entry *Entry) error { entry.Size = 7; return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.Bind(19); err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", 19, batch.Payload()); err != nil {
		t.Fatal(err)
	}
	if err := batch.Publish(18); !errors.Is(err, ErrPreparedModificationSequence) {
		t.Fatalf("mismatch error=%v", err)
	}
	if !ns.RecoveryRequired() {
		t.Fatal("mismatch did not enter sticky recovery")
	}
	done := make(chan struct{})
	go func() {
		ns.mutationMu.Lock()
		ns.mutationMu.Unlock()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("mismatch retained the namespace mutation reservation")
	}
	after, err := ns.Get(first.Inode)
	if err != nil || after.Size != 0 {
		t.Fatalf("mismatch published RAM entry=%+v err=%v", after, err)
	}
}

func TestPrepareModificationBatchRejectsDuplicateInode(t *testing.T) {
	ns, _, first := newPreparedModificationFixture(t)
	preparer, err := ns.BeginPreparedModification(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if batch, err := preparer.PrepareBatch(context.Background(), []ModificationBatchItem{
		{Inode: first.Inode, Change: func(entry *Entry) error { entry.Size = 1; return nil }},
		{Inode: first.Inode, Change: func(entry *Entry) error { entry.Size = 2; return nil }},
	}); !errors.Is(err, ErrInvalidEntry) || batch != nil {
		t.Fatalf("duplicate batch=%v err=%v", batch, err)
	}
	if _, err := ns.Modify(context.Background(), first.Inode, func(entry *Entry) error { entry.Size = 4; return nil }); err != nil {
		t.Fatal(err)
	}
}
