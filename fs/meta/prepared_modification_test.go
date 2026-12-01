package meta

import (
	"context"
	"errors"
	"sync"
	"testing"
)

type preparedTestEngine struct {
	Engine
	mu sync.Mutex
}

func (e *preparedTestEngine) PrepareReplication(ctx context.Context, fn func(Tx) error) ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return PrepareReplication(ctx, e.Engine, fn)
}

func newPreparedModificationFixture(t *testing.T) (*Namespace, *preparedTestEngine, Entry) {
	t.Helper()
	base := NewMemoryEngine()
	engine := &preparedTestEngine{Engine: base}
	ns, err := OpenNamespace(t.Context(), engine)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := ns.Create(t.Context(), 1, "file", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return ns, engine, entry
}

func TestPrepareModificationPublishesOnlyAfterExactApply(t *testing.T) {
	ns, engine, entry := newPreparedModificationFixture(t)
	const size = int64(4096)
	const sequence = uint64(7)
	plan, err := ns.PrepareModification(t.Context(), entry.Inode, nil, func(e *Entry) error {
		e.Size = size
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Publish(sequence); !errors.Is(err, ErrPreparedModificationUnbound) {
		t.Fatalf("publish before Bind error=%v", err)
	}
	if err := plan.Bind(sequence); err != nil {
		t.Fatal(err)
	}
	if err := plan.Bind(sequence + 1); !errors.Is(err, ErrPreparedModificationSequence) {
		t.Fatalf("rebind error=%v", err)
	}
	if plan.Sequence() != sequence || len(plan.Payload()) == 0 || plan.Entry().Size != size {
		t.Fatalf("unexpected plan sequence=%d payload=%d entry=%+v", plan.Sequence(), len(plan.Payload()), plan.Entry())
	}
	before, err := ns.Get(entry.Inode)
	if err != nil || before.Size != 0 {
		t.Fatalf("prepare published namespace RAM: %+v err=%v", before, err)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", sequence, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	stillOld, err := ns.Get(entry.Inode)
	if err != nil || stillOld.Size != 0 {
		t.Fatalf("native apply published namespace RAM before Publish: %+v err=%v", stillOld, err)
	}
	if err := plan.Publish(sequence); err != nil {
		t.Fatal(err)
	}
	after, err := ns.Get(entry.Inode)
	if err != nil || after.Size != size {
		t.Fatalf("published entry=%+v err=%v", after, err)
	}
	if err := plan.Publish(sequence); !errors.Is(err, ErrPreparedModificationConsumed) {
		t.Fatalf("second Publish error=%v", err)
	}
	plan.Abort()
}

func TestPrepareModificationSequenceMismatchConsumesWithoutRAM(t *testing.T) {
	ns, engine, entry := newPreparedModificationFixture(t)
	plan, err := ns.PrepareModification(t.Context(), entry.Inode, nil, func(e *Entry) error {
		e.Size = 11
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Bind(9); err != nil {
		t.Fatal(err)
	}
	if err := ApplyReplication(t.Context(), engine.Engine, "namespace", 9, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	if err := plan.Publish(8); !errors.Is(err, ErrPreparedModificationSequence) {
		t.Fatalf("mismatched sequence error=%v", err)
	}
	after, err := ns.Get(entry.Inode)
	if err != nil || after.Size != 0 {
		t.Fatalf("sequence mismatch published RAM: %+v err=%v", after, err)
	}
	plan.Abort()
}

func TestPrepareModificationAdmissionAndFailureReleaseNamespaceGate(t *testing.T) {
	ns, _, entry := newPreparedModificationFixture(t)
	refusal := errors.New("lease refused")
	if plan, err := ns.PrepareModification(t.Context(), entry.Inode, func(context.Context) error { return refusal }, func(e *Entry) error {
		e.Size = 5
		return nil
	}); !errors.Is(err, refusal) || plan != nil {
		t.Fatalf("admission plan=%v err=%v", plan, err)
	}
	if plan, err := ns.PrepareModification(t.Context(), entry.Inode, nil, func(*Entry) error {
		return refusal
	}); !errors.Is(err, refusal) || plan != nil {
		t.Fatalf("change plan=%v err=%v", plan, err)
	}
	// Both failures must release mutationMu so the ordinary scalar path remains
	// available and no unpublished image can survive in RAM.
	updated, err := ns.Modify(t.Context(), entry.Inode, func(e *Entry) error {
		e.Size = 3
		return nil
	})
	if err != nil || updated.Size != 3 {
		t.Fatalf("scalar modify after failures=%+v err=%v", updated, err)
	}
}

func TestPrepareModificationAbortDoesNotPublish(t *testing.T) {
	ns, _, entry := newPreparedModificationFixture(t)
	plan, err := ns.PrepareModification(t.Context(), entry.Inode, nil, func(e *Entry) error {
		e.Size = 17
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Bind(4); err != nil {
		t.Fatal(err)
	}
	plan.Abort()
	plan.Abort()
	if err := plan.Publish(4); !errors.Is(err, ErrPreparedModificationConsumed) {
		t.Fatalf("Publish after Abort error=%v", err)
	}
	after, err := ns.Get(entry.Inode)
	if err != nil || after.Size != 0 {
		t.Fatalf("aborted plan published RAM: %+v err=%v", after, err)
	}
}
