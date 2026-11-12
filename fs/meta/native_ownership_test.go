package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"testing"
)

func nativeOwnershipModel(t *testing.T, root *nativeNode, want map[string]string) {
	t.Helper()
	nativeCheckAVL(t, root, nil, nil)
	got := make(map[string]string)
	it := nativeSeek(root, "")
	for n := it.next(); n != nil; n = it.next() {
		got[n.key] = string(n.value)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tree differs: got %d keys, want %d", len(got), len(want))
	}
}
func nativeOwnershipCopy(want map[string]string) map[string]string {
	result := make(map[string]string, len(want))
	for k, v := range want {
		result[k] = v
	}
	return result
}
func nativeOwnershipSeed(count int) (*nativeNode, map[string]string) {
	var root *nativeNode
	want := make(map[string]string, count)
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("k%04d", i)
		value := fmt.Sprintf("v%04d", i)
		root = nativePut(root, key, []byte(value))
		want[key] = value
	}
	return root, want
}

func TestNativePrivateAVLRandomizedSnapshots(t *testing.T) {
	root, want := nativeOwnershipSeed(400)
	roots := []*nativeNode{root}
	models := []map[string]string{nativeOwnershipCopy(want)}
	owner := &nativeTreeOwner{}
	rng := rand.New(rand.NewSource(20261113))
	for i := 0; i < 4000; i++ {
		key := fmt.Sprintf("k%04d", rng.Intn(800))
		if rng.Intn(3) == 0 {
			root = owner.delete(root, key)
			delete(want, key)
		} else {
			value := fmt.Sprintf("v%05d", i)
			root = owner.put(root, key, []byte(value))
			want[key] = value
		}
		nativeCheckAVL(t, root, nil, nil)
		if i%199 == 0 {
			roots = append(roots, root)
			models = append(models, nativeOwnershipCopy(want))
			owner.freeze()
		}
	}
	nativeOwnershipModel(t, root, want)
	for i, old := range roots {
		nativeOwnershipModel(t, old, models[i])
	}
}

func TestNativePrivateWriteIterationSnapshots(t *testing.T) {
	for _, method := range []string{"range", "foreach", "buckets"} {
		t.Run(method, func(t *testing.T) {
			ctx := context.Background()
			var original *nativeNode
			for _, bucket := range []string{"a", "b", "c"} {
				for _, key := range []string{"0", "1", "2", "3", "4", "5", "6"} {
					encoded, _ := nativeKey([]byte(bucket), []byte(key))
					original = nativePut(original, encoded, []byte(bucket+key))
				}
			}
			tx := &nativeWriteTx{nativeReadTx: nativeReadTx{root: original, ctx: ctx}, bytes: 4}
			// Ensure the iterator captures nodes already private to this attempt.
			for i := 0; i <= nativeOwnerFunctionalPrefix; i++ {
				if err := tx.Put([]byte("a"), []byte("0"), []byte("changed")); err != nil {
					t.Fatal(err)
				}
			}
			captured := tx.root
			expected := map[string]string{}
			it := nativeSeek(captured, "")
			for n := it.next(); n != nil; n = it.next() {
				expected[n.key] = string(n.value)
			}
			var seen []string
			mutate := func(key []byte) error {
				// Remove the current and future keys, forcing rotations, then insert data
				// on both sides. The active iterator must retain its initial root.
				if err := tx.Delete([]byte("a"), key); err != nil {
					return err
				}
				if err := tx.Delete([]byte("a"), []byte("4")); err != nil {
					return err
				}
				if err := tx.Put([]byte("a"), []byte("-"), []byte("new")); err != nil {
					return err
				}
				beforeNested := tx.root
				var nested []string
				err := tx.Range([]byte("a"), nil, nil, func(k, v []byte) (bool, error) {
					nested = append(nested, string(k))
					return true, tx.Put([]byte("a"), []byte("z"), []byte("later"))
				})
				if err != nil {
					return err
				}
				if len(nested) == 0 {
					return errors.New("nested range unexpectedly empty")
				}
				// The nested iteration's root must survive further outer mutations.
				if _, ok := nativeGet(beforeNested, mustNativeOwnershipKey("a", "z")); !ok && nested[len(nested)-1] == "z" {
					return errors.New("nested snapshot advanced")
				}
				return nil
			}
			switch method {
			case "range":
				err := tx.Range([]byte("a"), nil, nil, func(k, v []byte) (bool, error) { seen = append(seen, string(k)); return true, mutate(k) })
				if err != nil {
					t.Fatal(err)
				}
			case "foreach":
				if err := tx.ForEach([]byte("a"), nil, func(k, v []byte) error { seen = append(seen, string(k)); return mutate(k) }); err != nil {
					t.Fatal(err)
				}
			case "buckets":
				if err := tx.Buckets(func(bucket []byte) error {
					seen = append(seen, string(bucket))
					if err := tx.ForEach(bucket, nil, func(k, v []byte) error { return tx.Delete(bucket, k) }); err != nil {
						return err
					}
					return tx.Put([]byte("d"), []byte("new"), []byte("new"))
				}); err != nil {
					t.Fatal(err)
				}
			}
			wantSeen := []string{"0", "1", "2", "3", "4", "5", "6"}
			if method == "buckets" {
				wantSeen = []string{"a", "b", "c"}
			}
			if !reflect.DeepEqual(seen, wantSeen) {
				t.Fatalf("%s iterator advanced: %q", method, seen)
			}
			nativeOwnershipModel(t, captured, expected)
			nativeCheckAVL(t, tx.root, nil, nil)
			// Get still returns owned bytes despite private node reuse.
			if err := tx.Put([]byte("owned"), []byte("key"), []byte("value")); err != nil {
				t.Fatal(err)
			}
			got, err := tx.Get([]byte("owned"), []byte("key"))
			if err != nil {
				t.Fatal(err)
			}
			got[0] = 'X'
			if again, _ := tx.Get([]byte("owned"), []byte("key")); string(again) != "value" {
				t.Fatal("Get leaked mutable private value")
			}
		})
	}
}
func mustNativeOwnershipKey(bucket, key string) string {
	encoded, err := nativeKey([]byte(bucket), []byte(key))
	if err != nil {
		panic(err)
	}
	return encoded
}

func TestNativePrepareOwnershipAcrossCallbacksAndFrames(t *testing.T) {
	ctx := context.Background()
	key := []byte("same")
	encoded, _ := nativeKey([]byte("b"), key)
	original := nativePut(nil, encoded, []byte("old"))
	engine := &NativeEngine{frameBudget: 40}
	var firstPrivate *nativeNode
	var updates []*nativeUpdate
	for i := 0; i < 8; i++ {
		value := []byte(fmt.Sprintf("value%d", i))
		index := i
		updates = append(updates, &nativeUpdate{ctx: ctx, async: true, fn: func(write Tx) error {
			tx := write.(*nativeWriteTx)
			if index > nativeOwnerFunctionalPrefix && tx.root != firstPrivate {
				return errors.New("ownership was not shared across callbacks")
			}
			if err := tx.Put([]byte("b"), key, value); err != nil {
				return err
			}
			if index == nativeOwnerFunctionalPrefix {
				firstPrivate = tx.root
			}
			value[0] = 'X' // Put owns its input; the frame and private tree must be stable.
			return nil
		}})
	}
	frames, root, failed, err := engine.prepareUpdates(original, updates)
	if err != nil || failed != nil {
		t.Fatal(failed, err)
	}
	if root == original || len(frames) != len(updates) {
		t.Fatal("expected private final root and callback frame boundaries", len(frames))
	}
	if v, _ := nativeGet(original, encoded); string(v) != "old" {
		t.Fatal("published root changed", string(v))
	}
	for i, frame := range frames {
		if len(frame.ops) != 1 || string(frame.ops[0].value) != fmt.Sprintf("value%d", i) {
			t.Fatalf("frame %d was mutated: %+v", i, frame.ops)
		}
	}
	if v, _ := nativeGet(root, encoded); string(v) != "value7" {
		t.Fatal("wrong final root", string(v))
	}
}

func TestNativeOwnershipFailureRollbackFromPublishedTree(t *testing.T) {
	for _, kind := range []string{"sync-callback", "async-callback", "append", "sync"} {
		t.Run(kind, func(t *testing.T) {
			e := openNativeTest(t, SyncNever)
			ctx := context.Background()
			bucket, key := []byte("b"), []byte("key")
			if err := e.Update(ctx, func(tx Tx) error { return tx.Put(bucket, key, []byte("old")) }); err != nil {
				t.Fatal(err)
			}
			original := e.root
			seq := e.seq
			sentinel := errors.New("injected failure")
			firstCalls := 0
			first := &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(tx Tx) error {
				firstCalls++
				for i := 0; i <= nativeOwnerFunctionalPrefix; i++ {
					if err := tx.Put(bucket, key, []byte("good")); err != nil {
						return err
					}
				}
				return nil
			}}
			bad := &nativeUpdate{ctx: ctx, async: kind == "async-callback", done: make(chan error, 1), fn: func(tx Tx) error {
				if err := tx.Put(bucket, key, []byte("bad")); err != nil {
					return err
				}
				return sentinel
			}}
			updates := []*nativeUpdate{first, bad}
			if kind == "append" || kind == "sync" {
				updates = updates[:1]
				fault := &nativeFaultFile{nativeFile: e.file}
				if kind == "append" {
					fault.writeError = sentinel
				} else {
					fault.syncError = sentinel
					e.policy = SyncAlways
				}
				e.file = fault
			}
			e.pending.Add(int64(len(updates)))
			e.commitUpdates(updates)
			for _, u := range updates {
				result := <-u.done
				if kind == "sync-callback" && u == first {
					if result != nil {
						t.Fatal(result)
					}
				} else if !errors.Is(result, sentinel) {
					t.Fatal("missing expected failure", result)
				}
			}
			old, _ := nativeGet(original, mustNativeOwnershipKey("b", "key"))
			if string(old) != "old" {
				t.Fatal("published snapshot mutated", string(old))
			}
			if kind == "sync-callback" {
				if firstCalls != 2 {
					t.Fatal("successful callback was not retried", firstCalls)
				}
				if got, _ := nativeGet(e.root, mustNativeOwnershipKey("b", "key")); string(got) != "good" {
					t.Fatal(string(got))
				}
			} else if e.root != original || e.seq != seq {
				t.Fatal("failed attempt was published")
			}
		})
	}
}

func TestNativeOwnershipCallbackValuesDoNotAliasOps(t *testing.T) {
	tx := &nativeWriteTx{nativeReadTx: nativeReadTx{ctx: context.Background()}, bytes: 4}
	value := []byte("first")
	if err := tx.Put([]byte("b"), []byte("key"), value); err != nil {
		t.Fatal(err)
	}
	first := tx.ops[0].value
	copy(value, []byte("other"))
	if err := tx.Put([]byte("b"), []byte("key"), []byte("second")); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, []byte("first")) {
		t.Fatal("node reuse changed prior WAL value", string(first))
	}
}

func TestNativeOwnershipFinalCancellationRetriesFromPublishedRoot(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	ctx := context.Background()
	bucket := []byte("b")
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put(bucket, []byte("old"), []byte("old")) }); err != nil {
		t.Fatal(err)
	}
	original := e.root
	firstCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	firstCalls, lastCalls := 0, 0
	first := &nativeUpdate{ctx: firstCtx, done: make(chan error, 1), fn: func(tx Tx) error {
		firstCalls++
		for i := 0; i <= nativeOwnerFunctionalPrefix; i++ {
			if err := tx.Put(bucket, []byte("cancelled"), []byte("bad")); err != nil {
				return err
			}
		}
		return nil
	}}
	last := &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(tx Tx) error {
		lastCalls++
		if err := tx.Put(bucket, []byte("accepted"), []byte("good")); err != nil {
			return err
		}
		cancel()
		return nil
	}}
	e.pending.Add(2)
	e.commitUpdates([]*nativeUpdate{first, last})
	if err := <-first.done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := <-last.done; err != nil {
		t.Fatal(err)
	}
	if firstCalls != 1 || lastCalls != 2 {
		t.Fatal("final cancellation did not retry remaining callbacks", firstCalls, lastCalls)
	}
	if _, ok := nativeGet(e.root, mustNativeOwnershipKey("b", "cancelled")); ok {
		t.Fatal("cancelled callback leaked into retry")
	}
	if _, ok := nativeGet(original, mustNativeOwnershipKey("b", "accepted")); ok {
		t.Fatal("published snapshot changed during failed attempt")
	}
	if got, _ := nativeGet(e.root, mustNativeOwnershipKey("b", "accepted")); string(got) != "good" {
		t.Fatal("retry missing", string(got))
	}
}

type nativeOwnershipSecondWriteFailure struct {
	nativeFile
	writes  int
	failure error
}

func (f *nativeOwnershipSecondWriteFailure) Write(p []byte) (int, error) {
	f.writes++
	if f.writes == 2 {
		return 0, f.failure
	}
	return f.nativeFile.Write(p)
}
func TestNativeOwnershipSplitAppendFailureKeepsPublishedSnapshot(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	ctx := context.Background()
	bucket := []byte("b")
	key := []byte("key")
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put(bucket, key, []byte("old")) }); err != nil {
		t.Fatal(err)
	}
	original, seq := e.root, e.seq
	failure := errors.New("second append failed")
	fault := &nativeOwnershipSecondWriteFailure{nativeFile: e.file, failure: failure}
	e.file = fault
	e.frameBudget = 40
	var updates []*nativeUpdate
	for _, value := range []string{"first", "second", "third", "fourth", "fifth", "sixth", "seventh", "eighth"} {
		updates = append(updates, &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(tx Tx) error { return tx.Put(bucket, key, []byte(value)) }})
	}
	e.pending.Add(int64(len(updates)))
	e.commitUpdates(updates)
	for _, update := range updates {
		if err := <-update.done; !errors.Is(err, failure) {
			t.Fatal(err)
		}
	}
	if fault.writes != 2 || e.root != original || e.seq != seq {
		t.Fatal("partially appended group was published", fault.writes, e.seq)
	}
	if got, _ := nativeGet(original, mustNativeOwnershipKey("b", "key")); string(got) != "old" {
		t.Fatal("old root was modified", string(got))
	}
	if err := e.Close(); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	// A complete prefix frame can replay after the sticky-error instance closes;
	// its original immutable operation must not contain a later callback's value.
	reopened, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, _ := nativeGet(reopened.root, mustNativeOwnershipKey("b", "key")); string(got) != "first" {
		t.Fatal("WAL prefix operation was overwritten", string(got))
	}
}
func TestNativeOwnershipDeleteAllPublishesNilRoot(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	ctx := context.Background()
	bucket, key := []byte("b"), []byte("key")
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put(bucket, key, []byte("value")) }); err != nil {
		t.Fatal(err)
	}
	original, seq := e.root, e.seq
	if err := e.Update(ctx, func(tx Tx) error { return tx.Delete(bucket, key) }); err != nil {
		t.Fatal(err)
	}
	if e.root != nil || e.seq != seq+1 {
		t.Fatal("nil final root confused with empty preparation", e.root, e.seq)
	}
	if got, _ := nativeGet(original, mustNativeOwnershipKey("b", "key")); string(got) != "value" {
		t.Fatal("old root changed")
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.root != nil {
		t.Fatal("delete-all did not survive reopen")
	}
}

func TestNativeOwnerSequenceSaturatesWithoutReuse(t *testing.T) {
	// Exercise a local allocator only. Never reset or exhaust the process-wide
	// allocator: other engines and concurrently running tests share its IDs.
	var sequence nativeOwnerSequence
	sequence.value.Store(nativeOwnerLimit - 2)
	results := make(chan uint64, 128)
	var workers sync.WaitGroup
	for i := 0; i < 32; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for j := 0; j < 4; j++ {
				results <- sequence.next()
			}
		}()
	}
	workers.Wait()
	close(results)
	seen := make(map[uint64]bool)
	for id := range results {
		if id == 0 {
			continue
		}
		if seen[id] || id < nativeOwnerLimit-1 || id > nativeOwnerLimit {
			t.Fatal("generation wrapped, repeated or exceeded its field", id)
		}
		seen[id] = true
	}
	if len(seen) != 2 || sequence.value.Load() != nativeOwnerLimit {
		t.Fatal("allocator did not saturate", seen, sequence.value.Load())
	}
	for i := 0; i < 8; i++ {
		if sequence.next() != 0 {
			t.Fatal("exhausted allocator reused an ownership generation")
		}
	}
}

func TestNativeOwnerGenerationsFreezeAndImmutableFallback(t *testing.T) {
	root, _ := nativeOwnershipSeed(20)
	owner := &nativeTreeOwner{}
	for i := 0; i <= nativeOwnerFunctionalPrefix; i++ {
		root = owner.put(root, "k0010", []byte("first"))
	}
	first, firstID := root, owner.generation
	if firstID == 0 || root.height>>nativeHeightBits != firstID {
		t.Fatal("private root lacks its generation", firstID)
	}
	owner.freeze()
	if owner.generation != 0 {
		t.Fatal("freeze did not reset the functional prefix")
	}
	for i := 0; i <= nativeOwnerFunctionalPrefix; i++ {
		root = owner.put(root, "k0010", []byte("second"))
	}
	if owner.generation == firstID {
		t.Fatal("reactivation reused a published generation")
	}
	if got, _ := nativeGet(first, "k0010"); string(got) != "first" {
		t.Fatal("freeze did not retain the captured root", string(got))
	}
	other := &nativeTreeOwner{}
	third := root
	for i := 0; i <= nativeOwnerFunctionalPrefix; i++ {
		third = other.put(third, "k0010", []byte("third"))
	}
	if other.generation == firstID || other.generation == owner.generation {
		t.Fatal("new attempt reused an earlier generation")
	}
	if got, _ := nativeGet(root, "k0010"); string(got) != "second" {
		t.Fatal("new attempt changed the published root", string(got))
	}
	nativeCheckAVL(t, third, nil, nil)
	// A saturated allocator returns zero. Such owners must never treat tag-zero
	// functional/replayed nodes as private, including repeated writes/deletes.
	fallback := &nativeTreeOwner{generation: nativeOwnerExhausted}
	fallback.freeze()
	if fallback.generation != nativeOwnerExhausted {
		t.Fatal("freeze reactivated an exhausted owner")
	}
	fourth := fallback.put(third, "k0010", []byte("fourth"))
	fifth := fallback.put(fourth, "k0010", []byte("fifth"))
	removed := fallback.delete(fifth, "k0010")
	for _, test := range []struct {
		root *nativeNode
		want string
	}{{third, "third"}, {fourth, "fourth"}, {fifth, "fifth"}} {
		if got, _ := nativeGet(test.root, "k0010"); string(got) != test.want {
			t.Fatal("functional fallback mutated an earlier root", string(got), test.want)
		}
		nativeCheckAVL(t, test.root, nil, nil)
	}
	if _, ok := nativeGet(removed, "k0010"); ok {
		t.Fatal("functional fallback delete failed")
	}
	nativeCheckAVL(t, removed, nil, nil)
	if fourth.height>>nativeHeightBits != 0 || fifth.height>>nativeHeightBits != 0 || removed.height>>nativeHeightBits != 0 {
		t.Fatal("functional fallback allocated private node tags")
	}
}

func TestNativeOwnershipFunctionalPrefixAndFreeze(t *testing.T) {
	for _, operation := range []string{"put", "delete"} {
		t.Run(operation, func(t *testing.T) {
			root, want := nativeOwnershipSeed(40)
			owner := &nativeTreeOwner{}
			roots := []*nativeNode{root}
			models := []map[string]string{nativeOwnershipCopy(want)}
			edit := func(index int) {
				key := fmt.Sprintf("k%04d", index)
				if operation == "delete" {
					root = owner.delete(root, key)
					delete(want, key)
				} else {
					value := fmt.Sprintf("updated%d", index)
					root = owner.put(root, key, []byte(value))
					want[key] = value
				}
			}
			for i := 0; i < nativeOwnerFunctionalPrefix; i++ {
				edit(i)
				if owner.generation != nativeOwnerPrefixStart+uint64(i) {
					t.Fatal("wrong functional-prefix state", i, owner.generation)
				}
				roots = append(roots, root)
				models = append(models, nativeOwnershipCopy(want))
			}
			edit(nativeOwnerFunctionalPrefix)
			firstID := owner.generation
			if firstID == 0 || firstID > nativeOwnerLimit {
				t.Fatal("fifth mutation did not activate private reuse", firstID)
			}
			edit(nativeOwnerFunctionalPrefix + 1)
			if owner.generation != firstID {
				t.Fatal("private mutations acquired another generation")
			}
			for i, old := range roots {
				nativeOwnershipModel(t, old, models[i])
			}
			// Iterator freezing must discard the private generation and restart the
			// measured four-edit guard. None of the snapshots may subsequently advance.
			roots = append(roots, root)
			models = append(models, nativeOwnershipCopy(want))
			owner.freeze()
			if owner.generation != 0 {
				t.Fatal("freeze did not reset the functional prefix")
			}
			for i := 0; i < nativeOwnerFunctionalPrefix; i++ {
				edit(i + 10)
				if owner.generation != nativeOwnerPrefixStart+uint64(i) {
					t.Fatal("freeze did not restart prefix", i, owner.generation)
				}
				roots = append(roots, root)
				models = append(models, nativeOwnershipCopy(want))
			}
			edit(20)
			if owner.generation == 0 || owner.generation > nativeOwnerLimit || owner.generation == firstID {
				t.Fatal("reactivation did not acquire a fresh private generation", firstID, owner.generation)
			}
			for i, old := range roots {
				nativeOwnershipModel(t, old, models[i])
			}
			nativeOwnershipModel(t, root, want)
		})
	}
}
