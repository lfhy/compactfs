package meta

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

type postCommitScopeTestKey struct{}

type postCommitScopeTestEngine struct {
	Engine
	updates, syncs, finishes int
	err                      error
}

func (e *postCommitScopeTestEngine) BeginPostCommitSync(ctx context.Context) (context.Context, func()) {
	var once sync.Once
	return context.WithValue(ctx, postCommitScopeTestKey{}, e), func() { once.Do(func() { e.finishes++ }) }
}
func (e *postCommitScopeTestEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if ctx.Value(postCommitScopeTestKey{}) != e {
		return errors.New("scope lost operation context on Update")
	}
	e.updates++
	return e.Engine.Update(ctx, fn)
}
func (e *postCommitScopeTestEngine) Sync(ctx context.Context) error {
	if ctx.Value(postCommitScopeTestKey{}) != e {
		return errors.New("scope lost operation context on Sync")
	}
	e.syncs++
	return e.err
}

type postCommitScopeTestAdmitted struct{ *postCommitScopeTestEngine }

func (*postCommitScopeTestAdmitted) HonorsCommitAdmission() {}

type postCommitScopeTestAdmissionOnly struct{ Engine }

func (*postCommitScopeTestAdmissionOnly) HonorsCommitAdmission() {}

type postCommitRangeTestProof struct{ revoked atomic.Int64 }

func (p *postCommitRangeTestProof) Revoke() { p.revoked.Add(1) }

type postCommitRangeTestEngine struct {
	*postCommitScopeTestEngine
	confirms atomic.Int64
	sequence atomic.Uint64
	used     atomic.Bool
}

func (e *postCommitRangeTestEngine) ConfirmPostCommitRange(_ context.Context, _ PostCommitRangeProof, sequence uint64) (bool, error) {
	e.confirms.Add(1)
	e.sequence.Store(sequence)
	return e.used.Load(), nil
}

type postCommitRangeAdmissionTestEngine struct{ *postCommitRangeTestEngine }

func (*postCommitRangeAdmissionTestEngine) HonorsCommitAdmission() {}

func TestScopePostCommitRangeCapabilityIsDelegatedOnlyWhenPresent(t *testing.T) {
	for _, admitted := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "admission"}[admitted], func(t *testing.T) {
			memory := NewMemoryEngine()
			defer memory.Close()
			base := &postCommitRangeTestEngine{
				postCommitScopeTestEngine: &postCommitScopeTestEngine{Engine: memory},
			}
			var engine Engine = base
			if admitted {
				engine = &postCommitRangeAdmissionTestEngine{base}
			}
			view, err := Scope(engine, "team")
			if err != nil {
				t.Fatal(err)
			}
			capability, ok := view.(PostCommitRangeSyncer)
			if !ok {
				t.Fatal("scope hid the explicit exact-range capability")
			}
			proof := new(postCommitRangeTestProof)
			used, err := capability.ConfirmPostCommitRange(t.Context(), proof, 19)
			if err != nil || used || base.confirms.Load() != 1 || base.sequence.Load() != 19 {
				t.Fatalf("delegated confirm used=%t err=%v calls=%d sequence=%d", used, err, base.confirms.Load(), base.sequence.Load())
			}
			base.used.Store(true)
			if used, err := capability.ConfirmPostCommitRange(t.Context(), proof, 20); err != nil || !used ||
				base.confirms.Load() != 2 || base.sequence.Load() != 20 {
				t.Fatalf("delegated exact confirm used=%t err=%v calls=%d sequence=%d", used, err, base.confirms.Load(), base.sequence.Load())
			}
			if err := view.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
	plain := NewMemoryEngine()
	defer plain.Close()
	view, err := Scope(plain, "team")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := view.(PostCommitRangeSyncer); ok {
		t.Fatal("scope invented exact-range support for an unsupported base")
	}
}

func TestScopePostCommitSyncCapabilityAndNativeError(t *testing.T) {
	for _, admitted := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "admission"}[admitted], func(t *testing.T) {
			memory := NewMemoryEngine()
			defer memory.Close()
			want := errors.New("native sync failure")
			base := &postCommitScopeTestEngine{Engine: memory, err: want}
			var engine Engine = base
			if admitted {
				engine = &postCommitScopeTestAdmitted{base}
			}
			view, err := Scope(engine, "team")
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := view.(CommitAdmissionEngine); ok != admitted {
				t.Fatal("scope changed its base's admission capability")
			}
			capability, ok := view.(PostCommitSyncer)
			if !ok {
				t.Fatal("explicit post-commit capability was hidden")
			}
			ctx, finish := capability.BeginPostCommitSync(t.Context())
			defer finish()
			if err := view.Update(ctx, func(tx Tx) error { return tx.Put([]byte("bucket"), []byte("key"), []byte("value")) }); err != nil {
				t.Fatal(err)
			}
			if err := view.(Syncer).Sync(ctx); !errors.Is(err, want) {
				t.Fatalf("native Sync error=%v want=%v", err, want)
			}
			finish()
			if base.updates != 1 || base.syncs != 1 || base.finishes != 1 {
				t.Fatalf("delegation Update/Sync/finish=%d/%d/%d", base.updates, base.syncs, base.finishes)
			}
			if err := view.Close(); err != nil {
				t.Fatal(err)
			}
			if err := view.View(t.Context(), func(tx ReadTx) error {
				value, err := tx.Get([]byte("bucket"), []byte("key"))
				if err == nil && string(value) != "value" {
					return errors.New("borrowed view lost its committed record")
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, engine := range []Engine{NewMemoryEngine(), &postCommitScopeTestAdmissionOnly{NewMemoryEngine()}} {
		view, err := Scope(engine, "team")
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := view.(PostCommitSyncer); ok {
			t.Fatal("scope invented post-commit support for an unsupported base")
		}
		_ = engine.Close()
	}
}
