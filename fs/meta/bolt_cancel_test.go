package meta

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Observe the request reaching the capacity-wait select without inspecting
// internal goroutine scheduling or adding work to the writer callback.
type boltQueueAdmissionContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *boltQueueAdmissionContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func waitBoltCancellationSignal(t *testing.T, signal <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal(label)
	}
}

// Hiding AsyncUpdater forces Namespace to wait for one synchronous transaction.
// The gate opens only after all native Tx edits and deliberately ignores ctx
// until release; the caller must report this callback's actual commit outcome.
type boltCancellationGate struct {
	Engine
	entered, release chan struct{}
	reject           bool
}

func (e *boltCancellationGate) Update(ctx context.Context, change func(Tx) error) error {
	return e.Engine.Update(ctx, func(tx Tx) error {
		if err := change(tx); err != nil {
			return err
		}
		close(e.entered)
		<-e.release
		if e.reject {
			return ctx.Err()
		}
		return nil
	})
}

func TestBoltSynchronousCancellationUsesWriterOutcome(t *testing.T) {
	for _, reject := range []bool{false, true} {
		name := "commit-after-cancel"
		if reject {
			name = "callback-cancels-and-rolls-back"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			engine, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			file, err := ns.Create(ctx, 1, "file", KindFile, 0o600, 12001, 12002)
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			before := ns.Snapshot()
			gate := &boltCancellationGate{Engine: engine, entered: make(chan struct{}), release: make(chan struct{}), reject: reject}
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(gate.release) }) }
			defer release()
			ns.store.Engine = gate
			base, cancel := context.WithCancel(ctx)
			defer cancel()
			mode := uint32(0o640)
			finished := make(chan error, 1)
			go func() {
				_, err := ns.UpdateAttributes(base, file.Inode, AttributeUpdate{Mode: &mode})
				finished <- err
			}()
			waitBoltCancellationSignal(t, gate.entered, "callback never reached commit gate")
			cancel()
			select {
			case err := <-finished:
				t.Fatal("Update returned before callback outcome", err)
			case <-time.After(20 * time.Millisecond):
			}
			release()
			var outcome error
			select {
			case outcome = <-finished:
			case <-time.After(3 * time.Second):
				t.Fatal("Update never reported writer outcome")
			}
			if reject {
				if !errors.Is(outcome, context.Canceled) {
					t.Fatal("callback cancellation not returned", outcome)
				}
			} else if outcome != nil {
				t.Fatal("committed callback reported cancellation", outcome)
			}
			if err := engine.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			persisted, err := (&EngineStore{Engine: engine}).Load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			after := ns.Snapshot()
			assertHardlinkSnapshot(t, after, persisted)
			if reject {
				if !reflect.DeepEqual(after, before) {
					t.Fatal("rejected callback changed Namespace")
				}
			} else if after.Entries[file.Inode].Mode != mode {
				t.Fatal("successful callback was not published to Namespace")
			}
		})
	}
}

func TestBoltSynchronousCancellationWhileQueueIsFull(t *testing.T) {
	engine, err := OpenBolt(filepath.Join(t.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	if err := engine.UpdateAsync(context.Background(), func(Tx) error {
		close(entered)
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	waitBoltCancellationSignal(t, entered, "writer never reached blocker")
	for i := 0; i < cap(engine.updates); i++ {
		if err := engine.UpdateAsync(context.Background(), func(Tx) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	request := &boltQueueAdmissionContext{Context: base, waiting: make(chan struct{})}
	var ran atomic.Bool
	finished := make(chan error, 1)
	go func() {
		finished <- engine.Update(request, func(tx Tx) error {
			ran.Store(true)
			return tx.Put([]byte("queue"), []byte("rejected"), []byte("bad"))
		})
	}()
	waitBoltCancellationSignal(t, request.waiting, "request never waited for queue capacity")
	cancel()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("unaccepted request did not cancel")
	}
	unblock()
	if err := engine.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ran.Load() || engine.pending.Load() != 0 {
		t.Fatal("canceled unaccepted callback executed or remained pending")
	}
	if err := engine.View(context.Background(), func(tx ReadTx) error {
		_, err := tx.Get([]byte("queue"), []byte("rejected"))
		if !errors.Is(err, ErrNotFound) {
			return errors.New("canceled unaccepted callback changed storage")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
