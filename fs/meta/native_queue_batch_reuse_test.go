package meta

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Exercise the real public admission and writer loop. In particular, two
// rejected callbacks and a canceled synchronous request shrink one drained
// group before later groups of different sizes use the writer again. This
// contract does not depend on queue element types or scratch buffer addresses.
func TestNativeQueueBatchFailureAndReuse(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	bucket := []byte("batch-reuse")
	want := make(map[string]string)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	waitCondition := func(what string, condition func() bool) {
		t.Helper()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for !condition() {
			select {
			case <-ticker.C:
			case <-timer.C:
				t.Fatalf("%s: queued=%d pending=%d", what, len(e.updates), e.pending.Load())
			}
		}
	}
	waitQueued := func(queued int) {
		t.Helper()
		waitCondition("requests did not enter the held writer's queue", func() bool {
			return len(e.updates) == queued && e.pending.Load() == int64(queued+1)
		})
	}

	// The callback is already executing before callers fill the queue. Defers
	// registered by the test release every gate before openNativeTest's Close
	// cleanup, including on an assertion failure.
	holdWriter := func(key string) func() {
		t.Helper()
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		t.Cleanup(unblock)
		if err := e.UpdateAsync(ctx, func(tx Tx) error {
			close(entered)
			<-release
			return tx.Put(bucket, []byte(key), []byte(key))
		}); err != nil {
			t.Fatal("admit writer gate:", err)
		}
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("writer did not enter gate:", ctx.Err())
		}
		waitQueued(0)
		want[key] = key
		return unblock
	}

	type completion struct {
		key string
		err error
	}
	collect := func(done <-chan completion, expected map[string]error) {
		t.Helper()
		seen := make(map[string]bool)
		for range expected {
			select {
			case result := <-done:
				wantErr, exists := expected[result.key]
				if !exists || seen[result.key] {
					t.Fatalf("unexpected or duplicate completion: %q", result.key)
				}
				seen[result.key] = true
				if !errors.Is(result.err, wantErr) {
					t.Fatalf("completion %q: got %v, want %v", result.key, result.err, wantErr)
				}
			case <-ctx.Done():
				t.Fatal("missing update completion:", ctx.Err())
			}
		}
		if err := e.Sync(ctx); err != nil {
			t.Fatal("sync completed group:", err)
		}
		if e.pending.Load() != 0 || len(e.updates) != 0 {
			t.Fatalf("completed group did not drain: pending=%d queued=%d", e.pending.Load(), len(e.updates))
		}
		select {
		case result := <-done:
			t.Fatalf("extra completion after Sync: %+v", result)
		default:
		}
	}
	checkKeys := func(engine *NativeEngine) {
		t.Helper()
		if err := engine.View(ctx, func(tx ReadTx) error {
			seen := make(map[string]bool)
			if err := tx.ForEach(bucket, nil, func(key, value []byte) error {
				k := string(key)
				v, exists := want[k]
				if !exists || seen[k] || string(value) != v {
					return fmt.Errorf("unexpected, duplicate or wrong stored value: %q=%q", key, value)
				}
				seen[k] = true
				return nil
			}); err != nil {
				return err
			}
			if len(seen) != len(want) {
				return fmt.Errorf("stored key count: got %d, want %d", len(seen), len(want))
			}
			return nil
		}); err != nil {
			t.Fatal("complete committed key set:", err)
		}
	}

	rejectFirst, rejectLater := errors.New("reject first position"), errors.New("reject later position")
	canceledCtx, stopCanceled := context.WithCancel(ctx)
	defer stopCanceled()
	type request struct {
		key      string
		previous string
		ctx      context.Context
		failure  error
		calls    atomic.Int32
	}
	requests := []*request{
		{key: "first/0", ctx: ctx},
		{key: "first/rejected-1", ctx: ctx, failure: rejectFirst},
		{key: "first/2", previous: "first/0", ctx: ctx},
		{key: "first/canceled-3", ctx: canceledCtx},
		{key: "first/4", previous: "first/2", ctx: ctx},
		{key: "first/rejected-5", ctx: ctx, failure: rejectLater},
		{key: "first/6", previous: "first/4", ctx: ctx},
	}
	firstDone := make(chan completion, len(requests)+1)
	expected := make(map[string]error)
	unblock := holdWriter("gate/first")
	defer unblock()
	for index, request := range requests {
		r := request
		expected[r.key] = r.failure
		if r.ctx == canceledCtx {
			expected[r.key] = context.Canceled
		} else if r.failure == nil {
			want[r.key] = r.key
		}
		go func() {
			err := e.Update(r.ctx, func(tx Tx) error {
				r.calls.Add(1)
				if r.previous != "" {
					value, err := tx.Get(bucket, []byte(r.previous))
					if err != nil || string(value) != r.previous {
						return fmt.Errorf("preceding successful edit %q missing: %q, %v", r.previous, value, err)
					}
				}
				if err := tx.Put(bucket, []byte(r.key), []byte(r.key)); err != nil {
					return err
				}
				return r.failure
			})
			firstDone <- completion{key: r.key, err: err}
		}()
		// The gate cannot finish and the writer cannot consume these requests.
		// Confirm each admission before starting the next caller, not just that
		// its goroutine was launched or its context's Done was consulted.
		waitQueued(index + 1)
	}
	stopCanceled()
	if canceledCtx.Err() != context.Canceled {
		t.Fatal("queued context was not canceled")
	}
	checkKeysBeforeRelease := func() {
		if err := e.View(ctx, func(tx ReadTx) error {
			return tx.ForEach(bucket, nil, func(_, _ []byte) error {
				return errors.New("held or queued edit became visible before commit")
			})
		}); err != nil {
			t.Fatal(err)
		}
	}
	checkKeysBeforeRelease()
	unblock()
	collect(firstDone, expected)
	// First errors and cancellation are removed in admission order. The
	// successful prefix is retried from the published root each time.
	wantCalls := []int32{4, 1, 3, 0, 2, 1, 1}
	for index, r := range requests {
		if got := r.calls.Load(); got != wantCalls[index] {
			t.Fatalf("callback %q calls: got %d, want %d", r.key, got, wantCalls[index])
		}
	}
	checkKeys(e)

	// More than 256 accepted async requests force another writer group; the
	// intervening small group and synchronous tails exercise reused storage
	// after the earlier group's in-place rejection/removal path.
	for round, size := range []int{300, 5, 257} {
		unblock := holdWriter(fmt.Sprintf("gate/%d", round))
		defer unblock()
		calls := make([]atomic.Int32, size+2)
		for index := 0; index < size; index++ {
			i := index
			key := fmt.Sprintf("round/%d/async/%03d", round, i)
			want[key] = key
			if err := e.UpdateAsync(ctx, func(tx Tx) error {
				calls[i].Add(1)
				return tx.Put(bucket, []byte(key), []byte(key))
			}); err != nil {
				t.Fatal("admit async edit:", err)
			}
			waitQueued(i + 1)
		}
		done := make(chan completion, 3)
		expected := make(map[string]error)
		for index := 0; index < 2; index++ {
			i := size + index
			key := fmt.Sprintf("round/%d/tail/%d", round, index)
			want[key], expected[key] = key, nil
			go func() {
				err := e.Update(ctx, func(tx Tx) error {
					calls[i].Add(1)
					return tx.Put(bucket, []byte(key), []byte(key))
				})
				done <- completion{key: key, err: err}
			}()
			waitQueued(size + index + 1)
		}
		unblock()
		collect(done, expected)
		for index := range calls {
			if got := calls[index].Load(); got != 1 {
				t.Fatalf("round %d callback %d calls: got %d, want 1", round, index, got)
			}
		}
		checkKeys(e)
	}
	if err := e.Close(); err != nil {
		t.Fatal("ordinary Close:", err)
	}
	fresh, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal("fresh ordinary reopen:", err)
	}
	defer fresh.Close()
	checkKeys(fresh)
	if err := fresh.Close(); err != nil {
		t.Fatal("fresh ordinary Close:", err)
	}
}
