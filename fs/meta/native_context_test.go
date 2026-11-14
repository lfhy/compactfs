package meta

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

// Inspect contexts only inside their transaction callback; neither Tx nor its
// callback-scoped context is retained across callbacks or preparation attempts.
func nativeContextContract(got, want context.Context, key, value any) error {
	deadline, hasDeadline := got.Deadline()
	wantDeadline, wantHasDeadline := want.Deadline()
	if got.Value(key) != value || got.Done() != want.Done() || hasDeadline != wantHasDeadline || !deadline.Equal(wantDeadline) || !errors.Is(got.Err(), want.Err()) || !errors.Is(context.Cause(got), context.Cause(want)) {
		return fmt.Errorf("callback context mismatch: value=%v deadline=%v/%v err=%v cause=%v", got.Value(key), deadline, hasDeadline, got.Err(), context.Cause(got))
	}
	return nil
}

func TestNativeContextAlternation(t *testing.T) {
	type contextKey struct{}
	key := contextKey{}
	cause := errors.New("caller cancellation cause")
	canceled, cancel := context.WithCancelCause(context.Background())
	cancel(cause)
	expired, stopExpired := context.WithDeadlineCause(context.Background(), time.Unix(1, 0), cause)
	defer stopExpired()
	live, stopLive := context.WithTimeout(context.Background(), time.Hour)
	defer stopLive()
	during, cancelDuring := context.WithCancelCause(context.Background())
	defer cancelDuring(nil)
	for _, test := range []struct {
		name   string
		parent context.Context
		cancel func()
		empty  bool
	}{
		{"canceled-cause", canceled, nil, false},
		{"expired-deadline-cause", expired, nil, false},
		{"live-deadline-empty", live, nil, true},
		{"already-detached", context.WithoutCancel(canceled), nil, false},
		{"cancel-during-callback", during, func() { cancelDuring(cause) }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			first, stopFirst := context.WithTimeout(context.WithValue(context.Background(), key, "first"), time.Hour)
			defer stopFirst()
			last, stopLast := context.WithCancel(context.WithValue(context.Background(), key, "last"))
			defer stopLast()
			value := &struct{ name string }{test.name}
			parent := context.WithValue(test.parent, key, value)
			detached := context.WithoutCancel(parent)
			middleValue := &struct{ name string }{"empty-" + test.name}
			middle, cancelMiddle := context.WithCancelCause(context.WithValue(live, key, middleValue))
			cancelMiddle(errors.New("middle caller cancellation cause"))
			nextValue := &struct{ name string }{"second-" + test.name}
			next, stopNext := context.WithDeadlineCause(context.WithValue(context.Background(), key, nextValue), time.Unix(2, 0), errors.New("second caller deadline cause"))
			defer stopNext()
			bucket := []byte("context")
			updates := []*nativeUpdate{
				{ctx: first, fn: func(write Tx) error {
					if err := nativeContextContract(write.(*nativeWriteTx).ctx, first, key, "first"); err != nil {
						return err
					}
					return write.Put(bucket, []byte("a"), []byte("first"))
				}},
				{ctx: parent, async: true, fn: func(write Tx) error {
					ctx := write.(*nativeWriteTx).ctx
					if err := nativeContextContract(ctx, detached, key, value); err != nil {
						return err
					}
					if test.cancel != nil {
						test.cancel()
					}
					if err := nativeContextContract(ctx, detached, key, value); err != nil || test.empty {
						return err
					}
					return write.Put(bucket, []byte("b"), []byte(test.name))
				}},
				{ctx: middle, async: true, fn: func(write Tx) error {
					return nativeContextContract(write.(*nativeWriteTx).ctx, context.WithoutCancel(middle), key, middleValue)
				}},
				{ctx: last, fn: func(write Tx) error {
					if err := nativeContextContract(write.(*nativeWriteTx).ctx, last, key, "last"); err != nil {
						return err
					}
					return write.Put(bucket, []byte("c"), []byte("last"))
				}},
				{ctx: next, async: true, fn: func(write Tx) error {
					if err := nativeContextContract(write.(*nativeWriteTx).ctx, context.WithoutCancel(next), key, nextValue); err != nil {
						return err
					}
					return write.Put(bucket, []byte("d"), []byte(nextValue.name))
				}},
			}
			e := &NativeEngine{frameBudget: nativeMaxPayload}
			frames, root, failed, err := e.prepareUpdates(nil, updates)
			if err != nil || failed != nil || len(frames) != 1 {
				t.Fatal("context alternation", failed, err, len(frames))
			}
			want := map[string]string{"a": "first", "c": "last", "d": nextValue.name}
			if !test.empty {
				want["b"] = test.name
			}
			got, err := nativePrepareEarlyBucket(nativeReadTx{root: root, ctx: context.Background()}, bucket)
			if err != nil || !reflect.DeepEqual(got, want) || len(frames[0].ops) != len(want) {
				t.Fatal("later context changed prepared contents", got, want, err)
			}
			for _, op := range frames[0].ops {
				_, name, splitErr := nativeSplitKey(op.key)
				if splitErr != nil || op.remove || string(op.value) != want[string(name)] {
					t.Fatal("later callback changed earlier frame value", string(name), string(op.value), splitErr)
				}
			}
		})
	}
}

func TestNativeContextCommitRetry(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	type contextKey struct{}
	key, bucket := contextKey{}, []byte("retry-context")
	parent, cancel := context.WithCancelCause(context.WithValue(context.Background(), key, "async"))
	cancel(errors.New("accepted caller is gone"))
	syncCtx, stop := context.WithTimeout(context.WithValue(context.Background(), key, "sync"), time.Hour)
	defer stop()
	rejected := errors.New("reject only this synchronous callback")
	firstCalls, badCalls, lastCalls := 0, 0, 0
	first := &nativeUpdate{ctx: parent, async: true, done: make(chan error, 1), fn: func(write Tx) error {
		firstCalls++
		if err := nativeContextContract(write.(*nativeWriteTx).ctx, context.WithoutCancel(parent), key, "async"); err != nil {
			return err
		}
		if _, err := write.Get(bucket, []byte("bad")); !errors.Is(err, ErrNotFound) {
			return fmt.Errorf("retry retained rejected write: %v", err)
		}
		return write.Put(bucket, []byte("good"), []byte("accepted"))
	}}
	bad := &nativeUpdate{ctx: syncCtx, done: make(chan error, 1), fn: func(write Tx) error {
		badCalls++
		if err := nativeContextContract(write.(*nativeWriteTx).ctx, syncCtx, key, "sync"); err != nil {
			return err
		}
		if err := write.Put(bucket, []byte("bad"), []byte("rejected")); err != nil {
			return err
		}
		return rejected
	}}
	last := &nativeUpdate{ctx: syncCtx, done: make(chan error, 1), fn: func(write Tx) error {
		lastCalls++
		if err := nativeContextContract(write.(*nativeWriteTx).ctx, syncCtx, key, "sync"); err != nil {
			return err
		}
		value, err := write.Get(bucket, []byte("good"))
		if err != nil || string(value) != "accepted" {
			return fmt.Errorf("retry lost accepted predecessor: %q: %v", value, err)
		}
		return nil
	}}
	e.pending.Add(3)
	e.commitUpdates([]*nativeUpdate{first, bad, last})
	for _, update := range []*nativeUpdate{first, bad, last} {
		want := error(nil)
		if update == bad {
			want = rejected
		}
		select {
		case err := <-update.done:
			if !errors.Is(err, want) {
				t.Fatal("wrong callback completion", err, want)
			}
		default:
			t.Fatal("commit returned without callback completion")
		}
	}
	if firstCalls != 2 || badCalls != 1 || lastCalls != 1 {
		t.Fatal("wrong whole-attempt retry counts", firstCalls, badCalls, lastCalls)
	}
	if err := e.View(context.Background(), func(read ReadTx) error {
		got, err := nativePrepareEarlyBucket(read, bucket)
		if err == nil && !reflect.DeepEqual(got, map[string]string{"good": "accepted"}) {
			return fmt.Errorf("wrong committed retry contents: %v", got)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestNativeContextNestedRange(t *testing.T) {
	type contextKey struct{}
	key, bucket := contextKey{}, []byte("nested-context")
	parent, cancel := context.WithCancelCause(context.WithValue(context.Background(), key, "nested"))
	cancel(errors.New("canceled before accepted callback"))
	var outer, nested []string
	updates := []*nativeUpdate{{ctx: parent, async: true, fn: func(write Tx) error {
		for _, name := range []string{"a", "b"} {
			if err := write.Put(bucket, []byte(name), []byte(name)); err != nil {
				return err
			}
		}
		return write.(RangeReadTx).Range(bucket, nil, nil, func(k, v []byte) (bool, error) {
			outer = append(outer, string(k)+"="+string(v))
			if err := nativeContextContract(write.(*nativeWriteTx).ctx, context.WithoutCancel(parent), key, "nested"); err != nil || len(outer) != 1 {
				return true, err
			}
			if err := write.Put(bucket, []byte("b"), []byte("new")); err != nil {
				return false, err
			}
			err := write.(RangeReadTx).Range(bucket, nil, nil, func(k, v []byte) (bool, error) {
				nested = append(nested, string(k)+"="+string(v))
				return true, nativeContextContract(write.(*nativeWriteTx).ctx, context.WithoutCancel(parent), key, "nested")
			})
			return true, err
		})
	}}}
	e := &NativeEngine{frameBudget: nativeMaxPayload}
	_, root, failed, err := e.prepareUpdates(nil, updates)
	got, readErr := nativePrepareEarlyBucket(nativeReadTx{root: root, ctx: context.Background()}, bucket)
	if err != nil || failed != nil || readErr != nil || !reflect.DeepEqual(outer, []string{"a=a", "b=b"}) || !reflect.DeepEqual(nested, []string{"a=a", "b=new"}) || !reflect.DeepEqual(got, map[string]string{"a": "a", "b": "new"}) {
		t.Fatal("detached nested iteration", failed, err, readErr, outer, nested, got)
	}
}
