package meta

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func nativePrepareEarlyBucket(read ReadTx, bucket []byte) (map[string]string, error) {
	got := make(map[string]string)
	err := read.ForEach(bucket, nil, func(key, value []byte) error {
		got[string(key)] = string(value)
		return nil
	})
	return got, err
}

// Iteration must retain its entry snapshot even when the first small callback
// already owns private nodes. Only an explicitly frozen root is retained for
// the cross-callback snapshot check; no Tx or un-frozen intermediate root is
// kept after its callback returns.
func TestNativePrepareSmallBatchNestedIterationContract(t *testing.T) {
	for edits := 1; edits <= 4; edits++ {
		t.Run(fmt.Sprintf("initial-edits-%d", edits), func(t *testing.T) {
			ctx := context.Background()
			bucket := []byte("early")
			original := nativePut(nil, mustNativeOwnershipKey("early", "a"), []byte("A"))
			original = nativePut(original, mustNativeOwnershipKey("early", "b"), []byte("B"))
			original = nativePut(original, mustNativeOwnershipKey("early", "c"), []byte("C"))
			var outer, nested []string
			var frozen *nativeNode
			updates := []*nativeUpdate{
				{ctx: ctx, async: true, fn: func(write Tx) error {
					for i := 0; i < edits; i++ {
						if err := write.Put(bucket, []byte("a"), []byte("first")); err != nil {
							return err
						}
					}
					return write.(RangeReadTx).Range(bucket, nil, nil, func(key, value []byte) (bool, error) {
						outer = append(outer, string(key)+"="+string(value))
						if len(outer) != 1 {
							return true, nil
						}
						if err := write.Put(bucket, []byte("a"), []byte("outer")); err != nil {
							return false, err
						}
						if err := write.Delete(bucket, []byte("c")); err != nil {
							return false, err
						}
						if err := write.Put(bucket, []byte("d"), []byte("D")); err != nil {
							return false, err
						}
						if err := write.(RangeReadTx).Range(bucket, nil, nil, func(innerKey, innerValue []byte) (bool, error) {
							nested = append(nested, string(innerKey)+"="+string(innerValue))
							if len(nested) != 1 {
								return true, nil
							}
							if err := write.Put(bucket, []byte("e"), []byte("E")); err != nil {
								return false, err
							}
							return true, write.Delete(bucket, []byte("b"))
						}); err != nil {
							return false, err
						}
						if string(key) != "a" || string(value) != "first" {
							return false, fmt.Errorf("nested iteration changed outer borrowed bytes: %q=%q", key, value)
						}
						return true, nil
					})
				}},
				{ctx: ctx, async: true, fn: func(write Tx) error {
					want := map[string]string{"a": "outer", "d": "D", "e": "E"}
					got, err := nativePrepareEarlyBucket(write, bucket)
					if err != nil || !reflect.DeepEqual(got, want) {
						return fmt.Errorf("next callback saw %v, want %v: %v", got, want, err)
					}
					// ForEach/Range has frozen this snapshot before user code.
					return write.(RangeReadTx).Range(bucket, nil, nil, func(_, _ []byte) (bool, error) {
						if frozen == nil {
							frozen = write.(*nativeWriteTx).root
						}
						return true, nil
					})
				}},
				{ctx: ctx, async: true, fn: func(write Tx) error {
					if err := write.Put(bucket, []byte("c"), []byte("restored")); err != nil {
						return err
					}
					return write.Delete(bucket, []byte("e"))
				}},
			}
			engine := &NativeEngine{frameBudget: nativeMaxPayload}
			_, final, failed, err := engine.prepareUpdates(original, updates)
			if err != nil || failed != nil {
				t.Fatal("small-batch preparation failed", failed, err)
			}
			if !reflect.DeepEqual(outer, []string{"a=first", "b=B", "c=C"}) {
				t.Fatal("outer iteration did not retain its entry snapshot", outer)
			}
			if !reflect.DeepEqual(nested, []string{"a=outer", "b=B", "d=D"}) {
				t.Fatal("nested iteration did not retain its entry snapshot", nested)
			}
			checks := []struct {
				name string
				root *nativeNode
				want map[string]string
			}{
				{"published", original, map[string]string{"a": "A", "b": "B", "c": "C"}},
				{"frozen read-only callback", frozen, map[string]string{"a": "outer", "d": "D", "e": "E"}},
				{"final", final, map[string]string{"a": "outer", "c": "restored", "d": "D"}},
			}
			for _, check := range checks {
				got, err := nativePrepareEarlyBucket(nativeReadTx{root: check.root, ctx: ctx}, bucket)
				if err != nil || !reflect.DeepEqual(got, check.want) {
					t.Fatalf("%s snapshot: got %v, want %v: %v", check.name, got, check.want, err)
				}
			}
		})
	}
}

// A failing synchronous callback removes only itself. Every remaining callback
// is prepared again from the published tree, including when the failed attempt
// contained fewer than five edits; its edits must not leak into that retry.
func TestNativePrepareSmallBatchFailureRetryContract(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	ctx := context.Background()
	bucket := []byte("retry")
	if err := e.Update(ctx, func(write Tx) error {
		if err := write.Put(bucket, []byte("key"), []byte("published")); err != nil {
			return err
		}
		return write.Put(bucket, []byte("sentinel"), []byte("steady"))
	}); err != nil {
		t.Fatal(err)
	}
	e.mu.RLock()
	original := e.root
	e.mu.RUnlock()
	wantPublished := map[string]string{"key": "published", "sentinel": "steady"}
	sentinel := errors.New("small-batch callback failure")
	firstCalls, badCalls, lastCalls := 0, 0, 0
	first := &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(write Tx) error {
		firstCalls++
		// Get does not introduce an iterator freeze before the small edits.
		for key, want := range wantPublished {
			got, err := write.Get(bucket, []byte(key))
			if err != nil || string(got) != want {
				return fmt.Errorf("attempt %d did not start from published %s: %q: %v", firstCalls, key, got, err)
			}
		}
		if _, err := write.Get(bucket, []byte("leak")); !errors.Is(err, ErrNotFound) {
			return fmt.Errorf("attempt %d retained failed callback's new key: %v", firstCalls, err)
		}
		return write.Put(bucket, []byte("key"), []byte("good"))
	}}
	bad := &nativeUpdate{ctx: ctx, done: make(chan error, 1), fn: func(write Tx) error {
		badCalls++
		if err := write.Put(bucket, []byte("leak"), []byte("bad")); err != nil {
			return err
		}
		if err := write.Put(bucket, []byte("key"), []byte("bad")); err != nil {
			return err
		}
		return sentinel
	}}
	last := &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(write Tx) error {
		lastCalls++
		got, err := nativePrepareEarlyBucket(write, bucket)
		want := map[string]string{"key": "good", "sentinel": "steady"}
		if err != nil || !reflect.DeepEqual(got, want) {
			return fmt.Errorf("retry retained failed callback edits: %v: %v", got, err)
		}
		return write.Put(bucket, []byte("accepted"), []byte("yes"))
	}}
	updates := []*nativeUpdate{first, bad, last}
	e.pending.Add(int64(len(updates)))
	e.commitUpdates(updates)
	// commitUpdates may compact its input slice when dropping the bad callback.
	for _, update := range []*nativeUpdate{first, bad, last} {
		result := <-update.done
		if update == bad {
			if !errors.Is(result, sentinel) {
				t.Fatal("missing synchronous callback failure", result)
			}
		} else if result != nil {
			t.Fatal("remaining callback failed", result)
		}
	}
	if firstCalls != 2 || badCalls != 1 || lastCalls != 1 {
		t.Fatal("wrong whole-attempt retry behavior", firstCalls, badCalls, lastCalls)
	}
	got, err := nativePrepareEarlyBucket(nativeReadTx{root: original, ctx: ctx}, bucket)
	if err != nil || !reflect.DeepEqual(got, wantPublished) {
		t.Fatal("failed attempt changed the published snapshot", got, err)
	}
	if err := e.View(ctx, func(read ReadTx) error {
		got, err := nativePrepareEarlyBucket(read, bucket)
		want := map[string]string{"accepted": "yes", "key": "good", "sentinel": "steady"}
		if err != nil || !reflect.DeepEqual(got, want) {
			return fmt.Errorf("wrong committed retry contents: %v: %v", got, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
