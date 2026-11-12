package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestNativePrepareCallbackContextsAndEmpty(t *testing.T) {
	type contextKey struct{}
	key := contextKey{}
	syncCtx, stop := context.WithTimeout(context.WithValue(context.Background(), key, "sync"), time.Minute)
	defer stop()
	asyncCtx, cancel := context.WithCancel(context.WithValue(context.Background(), key, "async"))
	cancel()
	ctxs := []context.Context{syncCtx, asyncCtx, context.WithValue(context.Background(), key, "empty"), syncCtx}
	updates := make([]*nativeUpdate, len(ctxs))
	for index, ctx := range ctxs {
		updates[index] = &nativeUpdate{ctx: ctx, async: index == 1, fn: func(write Tx) error {
			tx := write.(*nativeWriteTx)
			if tx.ctx.Value(key) != ctx.Value(key) || tx.ctx.Err() != nil {
				return fmt.Errorf("callback %d inherited another context", index)
			}
			if index == 1 {
				if tx.ctx.Done() != nil {
					return errors.New("accepted async callback retained cancellation")
				}
			} else if tx.ctx.Done() != ctx.Done() {
				return errors.New("synchronous callback lost cancellation")
			}
			if tx.bytes != 4 || len(tx.ops) != 0 {
				return fmt.Errorf("callback %d inherited previous transaction limits/ops", index)
			}
			if index == 2 {
				// A read-only callback must neither replay earlier ops nor lose the
				// previous callback's tree while changing contexts.
				got, err := tx.Get([]byte("contexts"), []byte("same"))
				if err != nil || string(got) != "value-1" {
					return fmt.Errorf("empty callback saw %q: %v", got, err)
				}
				return nil
			}
			return tx.Put([]byte("contexts"), []byte("same"), []byte(fmt.Sprintf("value-%d", index)))
		}}
	}
	engine := &NativeEngine{frameBudget: nativeMaxPayload}
	frames, root, failed, err := engine.prepareUpdates(nil, updates)
	if err != nil || failed != nil || len(frames) != 1 || len(frames[0].ops) != 3 {
		t.Fatal("callback context/empty preparation failed", len(frames), failed, err)
	}
	for index, want := range []string{"value-0", "value-1", "value-3"} {
		if got := string(frames[0].ops[index].value); got != want {
			t.Fatalf("later callback changed op %d: %q != %q", index, got, want)
		}
	}
	encoded, _ := nativeKey([]byte("contexts"), []byte("same"))
	if value, ok := nativeGet(root, encoded); !ok || string(value) != "value-3" {
		t.Fatal("wrong final context tree", string(value), ok)
	}
}

func TestNativePrepareScratchLengthsAndFrameValues(t *testing.T) {
	// A large callback is legal, but its descriptor capacity must not be kept
	// as the scratch for the following small/empty callback. Changing sizes and
	// repeated keys also expose a frame that accidentally borrows tx.ops.
	counts := []int{1, 8, 0, 257, 1, 4, 0, 2}
	updates := make([]*nativeUpdate, len(counts))
	var want []nativeMutation
	model := make(map[string]string)
	for group, count := range counts {
		operations := make([]nativeMutation, count)
		for edit := range operations {
			key, _ := nativeKey([]byte("scratch"), []byte(fmt.Sprintf("key-%d", edit%7)))
			operations[edit] = nativeMutation{key: key, value: bytes.Repeat([]byte{byte(group), byte(edit)}, edit%17)}
			if edit%5 == 4 {
				operations[edit].remove = true
				operations[edit].value = nil
				delete(model, key)
			} else {
				model[key] = string(operations[edit].value)
			}
		}
		want = append(want, operations...)
		updates[group] = &nativeUpdate{ctx: context.Background(), fn: func(write Tx) error {
			tx := write.(*nativeWriteTx)
			if tx.bytes != 4 || len(tx.ops) != 0 || cap(tx.ops) > nativePreparedOpsRetainLimit {
				return fmt.Errorf("callback %d retained an oversized/unfinished transaction", group)
			}
			for _, previous := range tx.ops[:cap(tx.ops)] {
				if previous.key != "" || previous.value != nil || previous.remove {
					return errors.New("scratch kept references from an earlier callback")
				}
			}
			for _, op := range operations {
				bucket, key, err := nativeSplitKey(op.key)
				if err != nil {
					return err
				}
				if op.remove {
					err = tx.Delete(bucket, key)
				} else {
					err = tx.Put(bucket, key, op.value)
				}
				if err != nil {
					return err
				}
			}
			return nil
		}}
	}
	engine := &NativeEngine{frameBudget: 220}
	frames, root, failed, err := engine.prepareUpdates(nil, updates)
	if err != nil || failed != nil || len(frames) < 3 {
		t.Fatal("changing-length preparation failed", len(frames), failed, err)
	}
	var actual []nativeMutation
	for index, frame := range frames {
		// Encode only after all callbacks reused/cleared scratch: each earlier
		// physical prefix must still contain its original operations and values.
		encoded, err := nativeEncodeFrame(uint64(index+1), frame.ops)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := nativeDecodePayload(encoded[nativeFrameSize:])
		if err != nil {
			t.Fatal(err)
		}
		actual = append(actual, decoded...)
	}
	if len(actual) != len(want) {
		t.Fatal("later scratch reuse changed a prepared frame operation count", len(actual), len(want))
	}
	for index, got := range actual {
		if got.key != want[index].key || got.remove != want[index].remove || !bytes.Equal(got.value, want[index].value) {
			t.Fatal("later scratch reuse changed a prepared frame prefix", index)
		}
	}
	nativeOwnershipModel(t, root, model)
}
