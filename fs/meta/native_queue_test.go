package meta

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type nativeQueueContext struct {
	context.Context
	waiting   chan struct{}
	once      sync.Once
	doneCalls atomic.Int64
}

func (c *nativeQueueContext) Done() <-chan struct{} {
	c.doneCalls.Add(1)
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}
func nativeQueueWait(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal(what)
	}
}
func nativeQueueBlockedWriter(t *testing.T, e *NativeEngine) func() {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	finished := make(chan error, 1)
	go func() {
		finished <- e.Update(context.Background(), func(Tx) error { close(entered); <-release; return nil })
	}()
	t.Cleanup(func() {
		unblock()
		select {
		case err := <-finished:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("blocked native writer did not stop")
		}
	})
	nativeQueueWait(t, entered, "native writer did not enter callback")
	return unblock
}

func TestNativeAsyncBatchBarrierAndIdleSync(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	// A long artificial collection window verifies that a synchronous barrier
	// ends collection, without asserting anything about disk performance.
	e.batchWindow = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 1000; i++ {
		key := []byte(fmt.Sprintf("%04d", i))
		if err := e.UpdateAsync(ctx, func(tx Tx) error { return tx.Put([]byte("queue"), key, []byte("value")) }); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	if e.pending.Load() != 0 || e.seq != 4 {
		t.Fatal("bounded grouping or barrier did not drain", e.pending.Load(), e.seq)
	}
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("queue"), []byte("sync"), []byte("done")) }); err != nil {
		t.Fatal(err)
	}
	before := e.seq
	if err := e.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if e.seq != before {
		t.Fatal("idle Sync appended an empty transaction")
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	count := 0
	if err := next.View(ctx, func(tx ReadTx) error {
		return tx.ForEach([]byte("queue"), nil, func(_, v []byte) error { count++; return nil })
	}); err != nil || count != 1001 {
		t.Fatal("accepted batch recovery", count, err)
	}
}

func TestNativeAsyncAdmissionCancellationAndQueueBackpressure(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	unblock := nativeQueueBlockedWriter(t, e)
	defer unblock()
	ctx, cancel := context.WithCancel(context.Background())
	if err := e.UpdateAsync(ctx, func(tx Tx) error { return tx.Put([]byte("queue"), []byte("accepted-before-cancel"), []byte("keep")) }); err != nil {
		t.Fatal(err)
	}
	cancel()
	for i := 1; i < 512; i++ {
		key := []byte(fmt.Sprintf("%04d", i))
		if err := e.UpdateAsync(context.Background(), func(tx Tx) error { return tx.Put([]byte("queue"), key, []byte("value")) }); err != nil {
			t.Fatal(err)
		}
	}
	if len(e.updates) != 512 || e.pending.Load() != 513 {
		t.Fatal("expected the real bounded queue to be full", len(e.updates), e.pending.Load())
	}
	base, stop := context.WithCancel(context.Background())
	waiting := &nativeQueueContext{Context: base, waiting: make(chan struct{})}
	finished := make(chan error, 1)
	var ran atomic.Bool
	go func() { finished <- e.UpdateAsync(waiting, func(tx Tx) error { ran.Store(true); return nil }) }()
	nativeQueueWait(t, waiting.waiting, "full queue caller never attempted admission")
	stop()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("full queue admission ignored cancellation")
	}
	if e.pending.Load() != 513 || ran.Load() {
		t.Fatal("rejected callback became pending or executed", e.pending.Load(), ran.Load())
	}
	// RAM snapshot readers do not queue behind the writer or queue capacity.
	read := make(chan error, 1)
	go func() {
		read <- e.View(context.Background(), func(tx ReadTx) error {
			_, err := tx.Get([]byte("queue"), []byte("accepted-before-cancel"))
			if !errors.Is(err, ErrNotFound) {
				return errors.New("not-yet-committed batch became visible")
			}
			return nil
		})
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("full queue blocked RAM reader")
	}
	unblock()
	if err := e.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := e.View(context.Background(), func(tx ReadTx) error {
		v, err := tx.Get([]byte("queue"), []byte("accepted-before-cancel"))
		if err == nil && string(v) != "keep" {
			return errors.New("wrong retained value")
		}
		return err
	}); err != nil {
		t.Fatal("cancellation dropped accepted callback", err)
	}
}

func TestNativeSynchronousCancellationBeforeAndAfterAppend(t *testing.T) {
	t.Run("before-callback", func(t *testing.T) {
		e := openNativeTest(t, SyncNever)
		unblock := nativeQueueBlockedWriter(t, e)
		defer unblock()
		base, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctx := &nativeQueueContext{Context: base, waiting: make(chan struct{})}
		var ran atomic.Bool
		finished := make(chan error, 1)
		go func() {
			finished <- e.Update(ctx, func(tx Tx) error { ran.Store(true); return tx.Put([]byte("queue"), []byte("rejected"), []byte("bad")) })
		}()
		nativeQueueWait(t, ctx.waiting, "sync request never entered queue admission")
		cancel()
		unblock()
		if err := <-finished; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if ran.Load() {
			t.Fatal("canceled queued callback executed")
		}
	})
	t.Run("after-append-start", func(t *testing.T) {
		e := openNativeTest(t, SyncAlways)
		fault := &nativeFaultFile{nativeFile: e.file, gateEntered: make(chan struct{}), gateRelease: make(chan struct{})}
		e.file = fault
		var once sync.Once
		unblock := func() { once.Do(func() { close(fault.gateRelease) }) }
		defer unblock()
		base, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctx := &nativeQueueContext{Context: base, waiting: make(chan struct{})}
		finished := make(chan error, 1)
		go func() {
			finished <- e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("queue"), []byte("committed"), []byte("keep")) })
		}()
		nativeQueueWait(t, fault.gateEntered, "sync append did not begin")
		cancel()
		unblock()
		if err := <-finished; err != nil {
			t.Fatal("accepted append returned request cancellation", err)
		}
		if ctx.doneCalls.Load() != 1 {
			t.Fatal("Update waited on cancellation after queue admission", ctx.doneCalls.Load())
		}
		if err := e.View(context.Background(), func(tx ReadTx) error { _, err := tx.Get([]byte("queue"), []byte("committed")); return err }); err != nil {
			t.Fatal(err)
		}
	})
}

func TestNativeBatchCallbackFailureRollbackAndRetry(t *testing.T) {
	t.Run("synchronous-failure", func(t *testing.T) {
		e := openNativeTest(t, SyncNever)
		ctx := context.Background()
		failure := errors.New("callback rejected")
		var calls int
		first := &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(tx Tx) error { calls++; return tx.Put([]byte("queue"), []byte("one"), []byte("1")) }}
		bad := &nativeUpdate{ctx: ctx, done: make(chan error, 1), fn: func(tx Tx) error {
			if err := tx.Put([]byte("queue"), []byte("bad"), []byte("bad")); err != nil {
				return err
			}
			return failure
		}}
		last := &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(tx Tx) error {
			v, err := tx.Get([]byte("queue"), []byte("one"))
			if err != nil {
				return err
			}
			return tx.Put([]byte("queue"), []byte("two"), v)
		}}
		e.pending.Add(3)
		e.commitUpdates([]*nativeUpdate{first, bad, last})
		if err := <-bad.done; !errors.Is(err, failure) {
			t.Fatal(err)
		}
		for _, update := range []*nativeUpdate{first, last} {
			if err := <-update.done; err != nil {
				t.Fatal(err)
			}
		}
		if calls != 2 || e.seq != 1 || e.pending.Load() != 0 {
			t.Fatal("batch was not retried atomically", calls, e.seq, e.pending.Load())
		}
		if err := e.View(ctx, func(tx ReadTx) error {
			if _, err := tx.Get([]byte("queue"), []byte("bad")); !errors.Is(err, ErrNotFound) {
				return errors.New("failed callback leaked writes")
			}
			_, err := tx.Get([]byte("queue"), []byte("two"))
			return err
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("accepted-async-failure", func(t *testing.T) {
		e := openNativeTest(t, SyncNever)
		ctx := context.Background()
		failure := errors.New("accepted callback failed")
		first := &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(tx Tx) error { return tx.Put([]byte("queue"), []byte("one"), []byte("1")) }}
		bad := &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(Tx) error { return failure }}
		e.pending.Add(2)
		e.commitUpdates([]*nativeUpdate{first, bad})
		for _, update := range []*nativeUpdate{first, bad} {
			if err := <-update.done; !errors.Is(err, failure) {
				t.Fatal(err)
			}
		}
		if e.root != nil || e.seq != 0 || e.pending.Load() != 0 {
			t.Fatal("failed async batch partially published")
		}
		if err := e.Barrier(ctx); !errors.Is(err, failure) {
			t.Fatal("barrier hid callback failure", err)
		}
		if err := e.Close(); !errors.Is(err, failure) {
			t.Fatal("Close hid callback failure", err)
		}
	})
}

func TestNativeCloseAndCompactDrainAcceptedQueue(t *testing.T) {
	for _, operation := range []string{"close", "compact"} {
		t.Run(operation, func(t *testing.T) {
			e := openNativeTest(t, SyncNever)
			ctx := context.Background()
			unblock := nativeQueueBlockedWriter(t, e)
			defer unblock()
			for i := 0; i < 300; i++ {
				key := []byte(fmt.Sprintf("%04d", i))
				if err := e.UpdateAsync(ctx, func(tx Tx) error { return tx.Put([]byte("queue"), key, []byte("value")) }); err != nil {
					t.Fatal(err)
				}
			}
			finished := make(chan error, 1)
			go func() {
				if operation == "close" {
					finished <- e.Close()
				} else {
					finished <- e.Compact(ctx)
				}
			}()
			unblock()
			select {
			case err := <-finished:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("queue drain deadlocked", operation)
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
			if err != nil {
				t.Fatal(err)
			}
			defer next.Close()
			count := 0
			if err := next.View(ctx, func(tx ReadTx) error {
				return tx.ForEach([]byte("queue"), nil, func(_, _ []byte) error { count++; return nil })
			}); err != nil || count != 300 {
				t.Fatal("accepted work lost at maintenance", operation, count, err)
			}
			if err := e.UpdateAsync(ctx, func(Tx) error { return nil }); err == nil {
				t.Fatal("closed engine accepted queue work")
			}
		})
	}
}

func TestNativeIntervalCloseDoesNotDeadlockWithPendingQueue(t *testing.T) {
	e, err := OpenNative(filepath.Join(t.TempDir(), "metadata"), NativeOptions{SyncPolicy: SyncInterval, SyncInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	unblock := nativeQueueBlockedWriter(t, e)
	defer unblock()
	if err := e.UpdateAsync(context.Background(), func(tx Tx) error { return tx.Put([]byte("queue"), []byte("last"), nil) }); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- e.Close() }()
	unblock()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close and periodic Sync deadlocked")
	}
}

// Small grouping limits force the multi-frame path without allocating huge
// values. Every callback remains an indivisible transaction; one root appears
// only after all complete frames have been accepted by the WAL.
func TestNativeBatchFrameSplitPublishesAtomically(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	e.frameBudget = 55
	fault := &nativeFaultFile{nativeFile: e.file, gateEntered: make(chan struct{}), gateRelease: make(chan struct{})}
	e.file = fault
	var once sync.Once
	unblock := func() { once.Do(func() { close(fault.gateRelease) }) }
	defer unblock()
	ctx := context.Background()
	var updates []*nativeUpdate
	for i := 0; i < 3; i++ {
		key := []byte(fmt.Sprintf("key%d", i))
		updates = append(updates, &nativeUpdate{ctx: ctx, async: true, done: make(chan error, 1), fn: func(tx Tx) error { return tx.Put([]byte("queue"), key, []byte("value")) }})
	}
	e.pending.Add(int64(len(updates)))
	finished := make(chan struct{})
	go func() { e.commitUpdates(updates); close(finished) }()
	nativeQueueWait(t, fault.gateEntered, "split batch did not reach append")
	if err := e.View(ctx, func(tx ReadTx) error {
		_, err := tx.Get([]byte("queue"), []byte("key0"))
		if !errors.Is(err, ErrNotFound) {
			return errors.New("partial split batch published")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	unblock()
	nativeQueueWait(t, finished, "split batch did not finish")
	for _, update := range updates {
		if err := <-update.done; err != nil {
			t.Fatal(err)
		}
	}
	if e.seq != 3 || e.pending.Load() != 0 {
		t.Fatal("small budget did not split only between callbacks", e.seq, e.pending.Load())
	}
	if err := e.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	count := 0
	if err := next.View(ctx, func(tx ReadTx) error {
		return tx.ForEach([]byte("queue"), nil, func(_, _ []byte) error { count++; return nil })
	}); err != nil || count != 3 {
		t.Fatal("split frame recovery", count, err)
	}
}

func TestNativeCloseRacesAsyncAdmission(t *testing.T) {
	e := openNativeTest(t, SyncNever)
	var accepted atomic.Int64
	start := make(chan struct{})
	var workers sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			<-start
			for i := 0; i < 64; i++ {
				key := []byte(fmt.Sprintf("%02d-%03d", worker, i))
				if err := e.UpdateAsync(context.Background(), func(tx Tx) error { return tx.Put([]byte("queue"), key, []byte("value")) }); err != nil {
					return
				}
				accepted.Add(1)
			}
		}(worker)
	}
	close(start)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	workers.Wait()
	next, err := OpenNative(e.directory, NativeOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	var count int64
	if err := next.View(context.Background(), func(tx ReadTx) error {
		return tx.ForEach([]byte("queue"), nil, func(_, _ []byte) error { count++; return nil })
	}); err != nil || count != accepted.Load() {
		t.Fatal("close raced accepted queue mutations", count, accepted.Load(), err)
	}
}
