package meta

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

// Hide optional transaction methods behind the public Tx contract. Keeping
// these input slice headers lets the fallback test observe copying without
// mutating a callback's private encoding or using the candidate's private API.
type attributeOwnedObservedTx struct {
	Tx
	inputs *[][]byte
}

func (tx attributeOwnedObservedTx) Put(bucket, key, value []byte) error {
	*tx.inputs = append(*tx.inputs, value)
	return tx.Tx.Put(bucket, key, value)
}

type attributeOwnedInlineEngine struct{ tx Tx }

func (e attributeOwnedInlineEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(e.tx)
}
func (e attributeOwnedInlineEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(e.tx)
}
func (attributeOwnedInlineEngine) Close() error { return nil }

func attributeOwnedCallback(kind string, inputs *[][]byte, fn func(Tx) error) func(Tx) error {
	return func(tx Tx) error {
		switch kind {
		case "native":
			return fn(tx)
		case "unknown":
			return fn(attributeOwnedObservedTx{Tx: tx, inputs: inputs})
		case "scoped":
			view, err := Scope(attributeOwnedInlineEngine{tx: attributeOwnedObservedTx{Tx: tx, inputs: inputs}}, "attribute-owner")
			if err != nil {
				return err
			}
			return view.Update(context.Background(), fn)
		default:
			return errors.New("unknown test transaction shape")
		}
	}
}

// This common test invokes actual Namespace callbacks on native transactions;
// the unknown wrapper and public Scope deliberately retain only public Put.
func TestUpdateAttributesDeferredVersionsAndRetry(t *testing.T) {
	for _, kind := range []string{"native", "unknown", "scoped"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			memory := NewMemoryEngine()
			defer memory.Close()
			ns, err := OpenNamespace(ctx, memory)
			if err != nil {
				t.Fatal(err)
			}
			file := createHardlinkEntry(t, ns, 1, "attribute-owner", KindFile)
			if _, err := ns.Link(ctx, file.Inode, 1, "alias"); err != nil {
				t.Fatal(err)
			}
			original := ns.Snapshot()
			old, err := encodeEntryMetadata(original.Entries[file.Inode])
			if err != nil {
				t.Fatal(err)
			}
			queue := &createDelayedEngine{Engine: memory}
			ns.store.Engine = queue
			caller, cancel := context.WithCancel(ctx)
			defer cancel()
			mode, uid, gid := uint32(0600), uint32(12001), uint32(12002)
			atime, mtime := time.Unix(-10, 123).UTC(), time.Unix(1700000000, 456).UTC()
			first, err := ns.UpdateAttributes(caller, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid, GID: &gid, AccessTime: &atime, ModTime: &mtime})
			if err != nil {
				t.Fatal(err)
			}
			wantFirst, err := encodeEntryMetadata(first)
			if err != nil {
				t.Fatal(err)
			}
			cancel() // An accepted callback still owns completion.
			mode, uid, gid, atime, mtime = 0, 0, 0, time.Time{}, time.Time{}
			first.Mode, first.UID, first.GID, first.Name = 0, 0, 0, "caller-overwrite"
			mode, uid, gid = 0640, 22001, 22002
			atime, mtime = time.Unix(0, 0).UTC(), time.Unix(1800000000, 789).UTC()
			second, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode, UID: &uid, GID: &gid, AccessTime: &atime, ModTime: &mtime})
			if err != nil {
				t.Fatal(err)
			}
			wantSecond, err := encodeEntryMetadata(second)
			if err != nil {
				t.Fatal(err)
			}
			mode, uid, gid, atime, mtime = 0, 0, 0, time.Time{}, time.Time{}
			if len(queue.accepted) != 2 {
				t.Fatalf("accepted callbacks=%d", len(queue.accepted))
			}
			current := ns.Snapshot()
			if current.Entries[file.Inode].Nlink != 2 || len(current.Dentries) != len(original.Dentries) {
				t.Fatal("attribute acceptance changed topology")
			}
			engine := &NativeEngine{frameBudget: nativeMaxPayload}
			var inputs [][]byte
			seed := attributeOwnedCallback(kind, &inputs, func(tx Tx) error { return tx.Put([]byte(entriesBucket), inodeKey(file.Inode), old) })
			seedFrames, root, failed, err := engine.prepareUpdates(nil, []*nativeUpdate{{ctx: ctx, fn: seed}})
			if err != nil || failed != nil || len(seedFrames) != 1 {
				t.Fatal("seed", failed, err)
			}
			key := seedFrames[0].ops[0].key
			updates := make([]*nativeUpdate, 2)
			for i, fn := range queue.accepted {
				updates[i] = &nativeUpdate{ctx: caller, async: true, fn: attributeOwnedCallback(kind, &inputs, fn)}
			}
			one, firstRoot, failed, err := engine.prepareUpdates(root, updates[:1])
			if err != nil || failed != nil || len(one) != 1 || len(one[0].ops) != 1 {
				t.Fatal("first", failed, err)
			}
			failure := errors.New("later callback rejects attempt")
			reject := &nativeUpdate{ctx: ctx, fn: func(Tx) error { return failure }}
			badFrames, badRoot, failed, err := engine.prepareUpdates(root, append(append([]*nativeUpdate(nil), updates...), reject))
			if !errors.Is(err, failure) || failed != reject || badRoot != nil || badFrames != nil {
				t.Fatal("failed attempt escaped", failed, err)
			}
			for attempt := 0; attempt < 2; attempt++ {
				inputs = nil
				frames, final, failed, err := engine.prepareUpdates(root, updates)
				if err != nil || failed != nil || len(frames) != 1 || len(frames[0].ops) != 2 {
					t.Fatal("retry", failed, err)
				}
				for i, want := range [][]byte{wantFirst, wantSecond} {
					op := frames[0].ops[i]
					if op.key != key || op.remove || !bytes.Equal(op.value, want) {
						t.Fatalf("attempt%d operation%d changed version", attempt, i)
					}
					if kind != "native" && (len(inputs) != 2 || &op.value[0] == &inputs[i][0]) {
						t.Fatal("public/scoped Put retained borrowed input")
					}
				}
				for _, check := range []struct {
					root  *nativeNode
					value []byte
				}{{root, old}, {firstRoot, wantFirst}, {final, wantSecond}} {
					got, ok := nativeGet(check.root, key)
					if !ok || !bytes.Equal(got, check.value) {
						t.Fatal("old or prepared version changed")
					}
				}
				if !bytes.Equal(one[0].ops[0].value, wantFirst) {
					t.Fatal("retry changed retained first frame")
				}
			}
		})
	}
}

type attributeOwnedRejectEngine struct {
	Engine
	failure error
	calls   int
}

func (e *attributeOwnedRejectEngine) UpdateAsync(ctx context.Context, fn func(Tx) error) error {
	return e.Engine.Update(ctx, func(tx Tx) error {
		e.calls++
		if err := fn(tx); err != nil {
			return err
		}
		return e.failure
	})
}

func TestUpdateAttributesRejectedCallbackDoesNotPublishOwnedValue(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryEngine()
	defer memory.Close()
	ns, err := OpenNamespace(ctx, memory)
	if err != nil {
		t.Fatal(err)
	}
	file := createHardlinkEntry(t, ns, 1, "rejected-attribute", KindFile)
	before := ns.Snapshot()
	failure := errors.New("reject after executing callback")
	guard := &attributeOwnedRejectEngine{Engine: memory, failure: failure}
	ns.store.Engine = guard
	mode := uint32(0)
	if _, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode}); !errors.Is(err, failure) || guard.calls != 1 {
		t.Fatal("accepted failed callback", guard.calls, err)
	}
	assertHardlinkSnapshot(t, ns.Snapshot(), before)
	persisted, err := (&EngineStore{Engine: memory}).Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertHardlinkSnapshot(t, persisted, before)
	guard.failure = nil
	accepted, err := ns.UpdateAttributes(ctx, file.Inode, AttributeUpdate{Mode: &mode})
	if err != nil || accepted.Mode != 0 || guard.calls != 2 {
		t.Fatal("subsequent request failed", guard.calls, err)
	}
	persisted, err = (&EngineStore{Engine: memory}).Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertHardlinkSnapshot(t, persisted, ns.Snapshot())
}
