package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

func TestMutationOutboxReadRangePages(t *testing.T) {
	const count = 8192
	for _, kind := range []string{EngineNative, EngineBolt} {
		t.Run(kind, func(t *testing.T) {
			base := openEventualRangeEngine(t, kind)
			seedEventualRangeOutbox(t, base, "namespace", count)
			seedEventualRangeOutbox(t, base, "namespace-longer", 2)
			tracked := &eventualRangeEngine{Engine: base, ranged: true}
			outbox, err := NewOutbox(tracked, "namespace")
			if err != nil {
				t.Fatal(err)
			}
			for _, page := range []struct {
				after uint64
				limit int
				want  int
			}{
				{0, 3, 3},
				{count - 17, 7, 7},
				{count - 10, 7, 7},
				{count - 3, 7, 3},
				{count, 7, 0},
				{count + 1, 7, 0},
				{^uint64(0), 7, 0},
			} {
				tracked.reset()
				got, err := outbox.Read(context.Background(), page.after, page.limit)
				if err != nil {
					t.Fatalf("read after %d: %v", page.after, err)
				}
				assertEventualRangePage(t, got, page.after, page.want)
				if tracked.rangeCalls != 1 || tracked.forEachCalls != 0 || tracked.visits != page.want {
					t.Fatalf("after %d: range=%d foreach=%d visits=%d, want 1/0/%d", page.after, tracked.rangeCalls, tracked.forEachCalls, tracked.visits, page.want)
				}
				if !bytes.Equal(tracked.after, mutationEventKey("namespace", page.after)) || !bytes.Equal(tracked.prefix, mutationEventPrefix("namespace")) {
					t.Fatalf("incorrect seek after %d: prefix=%x cursor=%x", page.after, tracked.prefix, tracked.after)
				}
				// Native Range reuses borrowed buffers. Pages and rereads must
				// continue to own their decoded payloads after those callbacks.
				if len(got) != 0 {
					got[0].Payload[0] ^= 255
					again, err := outbox.Read(context.Background(), page.after, page.limit)
					if err != nil {
						t.Fatal(err)
					}
					assertEventualRangePage(t, again, page.after, page.want)
				}
			}
			// A gap before the cursor does not invalidate a later page, but
			// encountering it in the requested interval must fail closed.
			if err := base.Update(context.Background(), func(tx Tx) error {
				return tx.Delete([]byte(mutationOutboxBucket), mutationEventKey("namespace", count-4))
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := outbox.Read(context.Background(), count-6, 7); !errors.Is(err, ErrMutationEventOrder) {
				t.Fatalf("late page skipped an interior gap: %v", err)
			}
			got, err := outbox.Read(context.Background(), count-3, 7)
			if err != nil {
				t.Fatal(err)
			}
			assertEventualRangePage(t, got, count-3, 3)
		})
	}
}

func TestMutationOutboxReadForEachFallback(t *testing.T) {
	base := NewMemoryEngine()
	t.Cleanup(func() { _ = base.Close() })
	seedEventualRangeOutbox(t, base, "namespace", 64)
	tracked := &eventualRangeEngine{Engine: base, allowForEach: true}
	outbox, err := NewOutbox(tracked, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	got, err := outbox.Read(context.Background(), 57, 3)
	if err != nil {
		t.Fatal(err)
	}
	assertEventualRangePage(t, got, 57, 3)
	if tracked.rangeCalls != 0 || tracked.forEachCalls != 1 || tracked.visits != 60 {
		t.Fatalf("fallback range=%d foreach=%d visits=%d, want 0/1/60", tracked.rangeCalls, tracked.forEachCalls, tracked.visits)
	}
}

func TestMutationOutboxReadRejectsMissingTail(t *testing.T) {
	for _, kind := range []string{EngineNative, EngineBolt} {
		for _, ranged := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/range=%t", kind, ranged), func(t *testing.T) {
				base := openEventualRangeEngine(t, kind)
				seedEventualRangeOutbox(t, base, "namespace", 8)
				// Simulate a corrupt store: the durable head still promises 8,
				// while the last two event records have disappeared.
				if err := base.Update(context.Background(), func(tx Tx) error {
					for _, sequence := range []uint64{7, 8} {
						if err := tx.Delete([]byte(mutationOutboxBucket), mutationEventKey("namespace", sequence)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				tracked := &eventualRangeEngine{Engine: base, ranged: ranged, allowForEach: !ranged}
				outbox, err := NewOutbox(tracked, "namespace")
				if err != nil {
					t.Fatal(err)
				}
				for _, after := range []uint64{4, 6, 7} {
					if got, err := outbox.Read(context.Background(), after, 8); !errors.Is(err, ErrMutationEventOrder) || got != nil {
						t.Fatalf("missing tail after %d returned events=%v err=%v", after, got, err)
					}
				}
				// A complete bounded page remains valid even if a later page
				// will discover the missing tail.
				got, err := outbox.Read(context.Background(), 4, 2)
				if err != nil {
					t.Fatal(err)
				}
				assertEventualRangePage(t, got, 4, 2)
				for _, after := range []uint64{8, 9, ^uint64(0)} {
					got, err := outbox.Read(context.Background(), after, 8)
					if err != nil || len(got) != 0 {
						t.Fatalf("read at/past head %d returned events=%v err=%v", after, got, err)
					}
				}
				// No surviving event at all must also report the promised head.
				if err := base.Update(context.Background(), func(tx Tx) error {
					return writeOutboxState(tx, "empty-corrupt", OutboxState{Head: 1})
				}); err != nil {
					t.Fatal(err)
				}
				empty, err := NewOutbox(tracked, "empty-corrupt")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := empty.Read(context.Background(), 0, 1); !errors.Is(err, ErrMutationEventOrder) {
					t.Fatalf("missing first event ignored durable head: %v", err)
				}
			})
		}
	}
}

// BenchmarkMutationOutboxReadBacklog measures warm outbox metadata reads from a
// fixed, fully retained 200,000-event backlog. Both paths use the same persisted
// engine; foreach hides only the optional Range interface. Fixture creation and
// its final Sync are outside the timer. There are no writes, network transfers,
// Namespace operations or file data in the measured section.
func BenchmarkMutationOutboxReadBacklog(b *testing.B) {
	const count = 200000
	for _, kind := range []string{EngineNative, EngineBolt} {
		b.Run(kind, func(b *testing.B) {
			base := openEventualRangeEngine(b, kind)
			seedEventualRangeOutbox(b, base, "namespace", count)
			if err := base.(Syncer).Sync(context.Background()); err != nil {
				b.Fatal(err)
			}
			for _, ranged := range []bool{true, false} {
				path := "range"
				if !ranged {
					path = "foreach"
				}
				for _, after := range []uint64{0, count - 16} {
					b.Run(fmt.Sprintf("%s/after=%d", path, after), func(b *testing.B) {
						tracked := &eventualRangeEngine{Engine: base, ranged: ranged, allowForEach: !ranged}
						outbox, err := NewOutbox(tracked, "namespace")
						if err != nil {
							b.Fatal(err)
						}
						b.ReportAllocs()
						b.ResetTimer()
						for i := 0; i < b.N; i++ {
							got, err := outbox.Read(context.Background(), after, 1)
							if err != nil || len(got) != 1 || got[0].Sequence != after+1 {
								b.Fatalf("read after %d: events=%v err=%v", after, got, err)
							}
						}
						b.StopTimer()
						b.ReportMetric(float64(tracked.visits)/float64(b.N), "records/op")
					})
				}
			}
		})
	}
}

const eventualRangePayload = `{"version":6,"operations":[]}`

func openEventualRangeEngine(tb testing.TB, kind string) Engine {
	tb.Helper()
	base, err := Open(Options{Path: filepath.Join(tb.TempDir(), "metadata"), Engine: kind, SyncPolicy: SyncNever})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = base.Close() })
	return base
}

func seedEventualRangeOutbox(tb testing.TB, base Engine, domain string, count int) {
	tb.Helper()
	// Bound setup transactions independently of the retained backlog size.
	for start := 1; start <= count; start += 1000 {
		end := min(start+1000, count+1)
		if err := base.Update(context.Background(), func(tx Tx) error {
			for sequence := start; sequence < end; sequence++ {
				event, err := NewMutationEvent(domain, uint64(sequence), []byte(eventualRangePayload))
				if err != nil {
					return err
				}
				if err := PutMutationEvent(tx, event); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
}

func assertEventualRangePage(t *testing.T, got []MutationEvent, after uint64, count int) {
	t.Helper()
	if len(got) != count {
		t.Fatalf("page after %d has %d events, want %d", after, len(got), count)
	}
	for i, event := range got {
		if event.Sequence != after+uint64(i)+1 || event.Domain != "namespace" || string(event.Payload) != eventualRangePayload {
			t.Fatalf("page after %d event %d has sequence=%d domain=%q payload=%q", after, i, event.Sequence, event.Domain, event.Payload)
		}
		if err := event.Validate(); err != nil {
			t.Fatalf("page after %d event %d: %v", after, i, err)
		}
	}
}

type eventualRangeEngine struct {
	Engine
	ranged        bool
	allowForEach  bool
	rangeCalls    int
	forEachCalls  int
	visits        int
	prefix, after []byte
}

func (e *eventualRangeEngine) reset() {
	e.rangeCalls, e.forEachCalls, e.visits = 0, 0, 0
	e.prefix, e.after = nil, nil
}

func (e *eventualRangeEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	return e.Engine.View(ctx, func(tx ReadTx) error {
		wrapped := eventualForEachTx{ReadTx: tx, engine: e}
		if e.ranged {
			return fn(eventualRangeTx{eventualForEachTx: wrapped})
		}
		return fn(wrapped)
	})
}

type eventualForEachTx struct {
	ReadTx
	engine *eventualRangeEngine
}

func (tx eventualForEachTx) ForEach(bucket, prefix []byte, fn func([]byte, []byte) error) error {
	tx.engine.forEachCalls++
	if !tx.engine.allowForEach {
		return errors.New("outbox used ForEach despite Range support")
	}
	return tx.ReadTx.ForEach(bucket, prefix, func(key, value []byte) error {
		tx.engine.visits++
		return fn(key, value)
	})
}

type eventualRangeTx struct{ eventualForEachTx }

func (tx eventualRangeTx) Range(bucket, prefix, after []byte, fn func([]byte, []byte) (bool, error)) error {
	ranged, ok := tx.ReadTx.(RangeReadTx)
	if !ok {
		return errors.New("test engine does not support Range")
	}
	tx.engine.rangeCalls++
	tx.engine.prefix, tx.engine.after = bytes.Clone(prefix), bytes.Clone(after)
	return ranged.Range(bucket, prefix, after, func(key, value []byte) (bool, error) {
		tx.engine.visits++
		return fn(key, value)
	})
}
