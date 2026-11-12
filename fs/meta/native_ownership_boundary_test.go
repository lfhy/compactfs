package meta

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

// A bucket callback must freeze its root before invoking user code itself.
// Calling ForEach first would also freeze ownership and hide a missing Buckets
// boundary, so this test mutates only through direct Put/Delete calls.
func TestNativeOwnershipBucketsDirectMutationSnapshot(t *testing.T) {
	tx := &nativeWriteTx{nativeReadTx: nativeReadTx{ctx: context.Background()}, bytes: 4}
	wantBefore := make(map[string]string)
	for _, bucket := range []string{"a", "b", "c"} {
		for i := 0; i < 7; i++ {
			key, value := fmt.Sprint(i), fmt.Sprintf("%s-%d", bucket, i)
			if err := tx.Put([]byte(bucket), []byte(key), []byte(value)); err != nil {
				t.Fatal(err)
			}
			wantBefore[mustNativeOwnershipKey(bucket, key)] = value
		}
	}
	// Explicitly enter private reuse before capturing the iterator's root. A
	// functional-only setup would hide a missing freeze at this boundary.
	for i := 0; i <= nativeOwnerFunctionalPrefix; i++ {
		if err := tx.Put([]byte("a"), []byte("0"), []byte("a-0")); err != nil {
			t.Fatal(err)
		}
	}
	if tx.owner.generation == 0 || tx.owner.generation > nativeOwnerLimit || tx.root.height>>nativeHeightBits != tx.owner.generation {
		t.Fatal("bucket snapshot did not start with a private root")
	}
	// Keep the iterator's initial tree to detect in-place rotations/deletion,
	// including cases where the resulting bucket names happen to look correct.
	captured := tx.root
	var seen []string
	if err := tx.Buckets(func(bucket []byte) error {
		seen = append(seen, string(bucket))
		for i := 0; i < 7; i++ {
			if err := tx.Delete(bucket, []byte(fmt.Sprint(i))); err != nil {
				return err
			}
		}
		return tx.Put([]byte("d"), []byte("new"), []byte("from-"+string(bucket)))
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(seen, []string{"a", "b", "c"}) {
		t.Fatalf("bucket callback changed its captured enumeration: %q", seen)
	}
	nativeOwnershipModel(t, captured, wantBefore)
	nativeOwnershipModel(t, tx.root, map[string]string{mustNativeOwnershipKey("d", "new"): "from-c"})
}

// Freezing in a read-only callback must also reach the next callback's owner
// value. Copying the owner back only after Put/Delete would reuse the earlier
// generation and mutate the root captured by the middle callback.
func TestNativeOwnershipFreezeTransfersAcrossCallbacks(t *testing.T) {
	for _, method := range []string{"range", "foreach", "buckets"} {
		for _, count := range []int{3, 256} {
			t.Run(fmt.Sprintf("%s/%d", method, count), func(t *testing.T) {
				bucket, key := []byte("b"), []byte("same")
				encoded := mustNativeOwnershipKey("b", "same")
				original := nativePut(nil, encoded, []byte("published"))
				engine := &NativeEngine{frameBudget: 40}
				type capturedRoot struct {
					root  *nativeNode
					value string
				}
				var captured []capturedRoot
				var updates []*nativeUpdate
				for i := 0; i < count; i++ {
					index := i
					updates = append(updates, &nativeUpdate{ctx: context.Background(), async: true, fn: func(write Tx) error {
						tx := write.(*nativeWriteTx)
						if index%2 == 0 {
							for edit := 0; edit <= nativeOwnerFunctionalPrefix; edit++ {
								if err := tx.Put(bucket, key, []byte(fmt.Sprintf("value%03d-%d", index, edit))); err != nil {
									return err
								}
							}
							return nil
						}
						if tx.owner.generation == 0 || tx.owner.generation > nativeOwnerLimit {
							t.Fatal("read-only callback did not start with a private generation")
						}
						value := fmt.Sprintf("value%03d-%d", index-1, nativeOwnerFunctionalPrefix)
						visit := func() error {
							captured = append(captured, capturedRoot{tx.root, value})
							return nil
						}
						// Do not write in this callback: the changed generation is its
						// only state that prepare must carry into the next transaction.
						switch method {
						case "range":
							return tx.Range(bucket, nil, nil, func(_, _ []byte) (bool, error) { return true, visit() })
						case "foreach":
							return tx.ForEach(bucket, nil, func(_, _ []byte) error { return visit() })
						default:
							return tx.Buckets(func(_ []byte) error { return visit() })
						}
					}})
				}
				frames, final, failed, err := engine.prepareUpdates(original, updates)
				if err != nil || failed != nil {
					t.Fatal(failed, err)
				}
				if len(captured) != count/2 || len(frames) != (count+1)/2 {
					t.Fatal("wrong iteration or callback frame count", len(captured), len(frames))
				}
				for index, snapshot := range captured {
					if got, _ := nativeGet(snapshot.root, encoded); string(got) != snapshot.value {
						t.Fatalf("captured root %d advanced after read-only %s callback: got %q, want %q", index, method, got, snapshot.value)
					}
					nativeCheckAVL(t, snapshot.root, nil, nil)
				}
				for index, frame := range frames {
					if len(frame.ops) != nativeOwnerFunctionalPrefix+1 {
						t.Fatal("callback was split across frames", index, len(frame.ops))
					}
					for edit, op := range frame.ops {
						want := fmt.Sprintf("value%03d-%d", index*2, edit)
						if op.key != encoded || op.remove || string(op.value) != want {
							t.Fatal("later callback changed an earlier frame", index, edit, want)
						}
					}
				}
				if got, _ := nativeGet(original, encoded); string(got) != "published" {
					t.Fatal("original published root changed", string(got))
				}
				if got, _ := nativeGet(final, encoded); string(got) != fmt.Sprintf("value%03d-%d", (count-1)&^1, nativeOwnerFunctionalPrefix) {
					t.Fatal("wrong final root", string(got))
				}
			})
		}
	}
}

// The functional prefix belongs to the whole prepare attempt, not to each
// callback. Missing-key deletes count too: they are successful edits recorded
// in the WAL, and must not restart or skip the shared ownership state.
func TestNativeOwnershipFunctionalPrefixAcrossCallbacks(t *testing.T) {
	bucket, key := []byte("b"), []byte("same")
	encoded := mustNativeOwnershipKey("b", "same")
	missing := mustNativeOwnershipKey("b", "absent")
	original := nativePut(nil, encoded, []byte("published"))
	previous := original
	var snapshots []*nativeNode
	var values []string
	var privateRoot *nativeNode
	var privateID uint64
	var updates []*nativeUpdate
	for i := 0; i < nativeOwnerFunctionalPrefix+2; i++ {
		index := i
		updates = append(updates, &nativeUpdate{ctx: context.Background(), async: true, fn: func(write Tx) error {
			tx := write.(*nativeWriteTx)
			if index == 1 || index == 3 {
				if err := tx.Delete(bucket, []byte("absent")); err != nil {
					return err
				}
			} else if err := tx.Put(bucket, key, []byte(fmt.Sprintf("value%d", index))); err != nil {
				return err
			}
			if index < nativeOwnerFunctionalPrefix {
				if tx.owner.generation != nativeOwnerPrefixStart+uint64(index) || tx.root.height>>nativeHeightBits != 0 || tx.root == previous {
					t.Fatalf("callback %d did not retain the shared functional prefix: state=%d", index, tx.owner.generation)
				}
				value, _ := nativeGet(tx.root, encoded)
				snapshots = append(snapshots, tx.root)
				values = append(values, string(value))
			} else if index == nativeOwnerFunctionalPrefix {
				privateID, privateRoot = tx.owner.generation, tx.root
				if privateID == 0 || privateID > nativeOwnerLimit || tx.root.height>>nativeHeightBits != privateID || tx.root == previous {
					t.Fatal("fifth callback did not acquire a private root", privateID)
				}
			} else if tx.owner.generation != privateID || tx.root != privateRoot {
				t.Fatal("sixth callback did not reuse the attempt's private root")
			}
			previous = tx.root
			return nil
		}})
	}
	engine := &NativeEngine{frameBudget: 40}
	frames, final, failed, err := engine.prepareUpdates(original, updates)
	if err != nil || failed != nil {
		t.Fatal(failed, err)
	}
	for i, snapshot := range snapshots {
		if got, _ := nativeGet(snapshot, encoded); string(got) != values[i] {
			t.Fatal("functional-prefix snapshot changed", i, string(got), values[i])
		}
		nativeCheckAVL(t, snapshot, nil, nil)
	}
	var operations []nativeMutation
	for _, frame := range frames {
		operations = append(operations, frame.ops...)
	}
	if len(operations) != len(updates) {
		t.Fatal("callback edits were omitted from prepared frames", len(operations), len(updates))
	}
	for index, op := range operations {
		if index == 1 || index == 3 {
			if !op.remove || op.key != missing {
				t.Fatal("missing-key delete was not retained", index, op)
			}
		} else if op.remove || op.key != encoded || string(op.value) != fmt.Sprintf("value%d", index) {
			t.Fatal("later reuse changed an earlier operation", index, op)
		}
	}
	if got, _ := nativeGet(original, encoded); string(got) != "published" {
		t.Fatal("published root changed", string(got))
	}
	if got, _ := nativeGet(final, encoded); string(got) != fmt.Sprintf("value%d", nativeOwnerFunctionalPrefix+1) {
		t.Fatal("wrong final root", string(got))
	}
}
