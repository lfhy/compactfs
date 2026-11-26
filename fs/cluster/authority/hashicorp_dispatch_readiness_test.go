package authority

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// A real single-member HashiCorp runtime commits to its Authority journal, then
// pauses before its native bbolt transaction, then fills the real upstream FSM
// dispatch queue with separately committed barriers. This is a local FSM/lifecycle
// regression, not a multi-process, cross-host or power-loss qualification.
func TestHashiCorpDispatchBacklogPreservesActivationAndWaitsAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	native, err := bolt.Open(filepath.Join(directory, "native.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = native.Close() })
	if err := native.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket([]byte("native")); return err }); err != nil {
		t.Fatal(err)
	}
	readNative := func(context.Context) (uint64, error) {
		var sequence uint64
		err := native.View(func(tx *bolt.Tx) error {
			if raw := tx.Bucket([]byte("native")).Get([]byte("sequence")); len(raw) != 0 {
				sequence = binary.BigEndian.Uint64(raw)
			}
			return nil
		})
		return sequence, err
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := hashicorpMarkerConfig(t, filepath.Join(directory, "authority"))
	cfg.Role, cfg.ReplicationTimeout = Leader, 5*time.Second
	cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise, cfg.Hashicorp.Members[0].Address = address, address, address
	cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock() // Release before Authority.Close, including failed assertions.
	if err := a.Register("native", func(call context.Context, sequence uint64, payload []byte) error {
		close(entered)
		select {
		case <-release:
		case <-call.Done():
			return call.Err()
		}
		return native.Update(func(tx *bolt.Tx) error {
			bucket := tx.Bucket([]byte("native"))
			if err := bucket.Put([]byte("value"), payload); err != nil {
				return err
			}
			var raw [8]byte
			binary.BigEndian.PutUint64(raw[:], sequence)
			return bucket.Put([]byte("sequence"), raw[:])
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("native", readNative); err != nil {
		t.Fatal(err)
	}
	if err := a.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatalf("activate HashiCorp runtime: %v", ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	before := a.Status()
	runtime, err := a.hashicorpRuntime()
	if err != nil {
		t.Fatal(err)
	}
	committed := make(chan error, 1)
	barrierCtx, cancelBarriers := context.WithCancel(ctx)
	var callers sync.WaitGroup
	defer func() {
		unblock()
		cancelBarriers()
		callers.Wait()
	}()
	callers.Add(1)
	go func() {
		defer callers.Done()
		_, err := a.Commit(ctx, "native", []byte("durable native payload"))
		committed <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("native Apply was not reached")
	}
	// Upstream AppliedIndex means dispatched to the FSM, not native completion.
	// Wait for that dispatch so this isolates the Authority's extra Pending
	// coupling, rather than its separate engine commit-to-dispatch interval.
	for !runtime.node.Status().Ready {
		select {
		case <-ctx.Done():
			t.Fatal("engine did not become ready while native Apply paused")
		case <-time.After(time.Millisecond):
		}
	}
	// HashiCorp Raft v1.8.0 creates fsmMutateCh with capacity 128
	// (api.go:560). processLogs enqueues a batch before publishing LastApplied
	// (raft.go:1304-1362). Commit each barrier separately so batching cannot
	// hide the full queue. The native callback above prevents its consumer
	// from draining even one of these barriers.
	const dispatchQueueCapacity = 128
	barrierResults := make(chan error, dispatchQueueCapacity+1)
	for round := 0; round <= dispatchQueueCapacity; round++ {
		previous := runtime.node.Status()
		callers.Add(1)
		go func() {
			defer callers.Done()
			barrierResults <- runtime.node.ReadBarrier(barrierCtx)
		}()
		for {
			observed := runtime.node.Status()
			if observed.Commit > previous.Commit && (round == dispatchQueueCapacity || observed.Applied >= observed.Commit) {
				break
			}
			select {
			case err := <-barrierResults:
				t.Fatalf("barrier returned before native Apply release: round=%d err=%v", round, err)
			case <-ctx.Done():
				t.Fatalf("barrier did not reach independent dispatch batch: round=%d status=%+v", round, observed)
			case <-time.After(time.Millisecond):
			}
		}
	}
	// The 129th barrier is durably committed but its dispatch blocks behind
	// the 128 batches. Observe a window longer than Meta's 100ms lifecycle
	// poll. No internal channel/state or Ready flag is overwritten by this test.
	window := time.NewTimer(120 * time.Millisecond)
	defer window.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
observe:
	for {
		observed := runtime.node.Status()
		if observed.Ready || observed.Commit <= observed.Applied || observed.State != "Leader" || observed.Term != before.Term {
			t.Fatalf("expected stable real commit-to-dispatch backlog: %+v", observed)
		}
		select {
		case <-window.C:
			break observe
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if sequence, err := readNative(ctx); err != nil || sequence != 0 {
		t.Fatalf("dispatch backlog passed paused native transaction: sequence=%d err=%v", sequence, err)
	}
	during := a.Status()
	if !during.Pending || during.Committed != before.Committed+1 || during.Applied != before.Applied {
		t.Fatalf("expected committed journal before paused native Apply: before=%+v during=%+v", before, during)
	}
	if !during.Ready || !during.Active || during.Term != before.Term || during.Activation != before.Activation {
		t.Fatalf("real dispatch backlog must not retire same activated generation: before=%+v during=%+v", before, during)
	}
	select {
	case err := <-committed:
		t.Fatalf("commit acknowledged before native transaction: %v", err)
	default:
	}
	if sequence, err := readNative(ctx); err != nil || sequence != 0 {
		t.Fatalf("paused native watermark=%d err=%v", sequence, err)
	}
	var invoked atomic.Bool
	for _, operation := range []struct {
		name string
		call func(context.Context) error
	}{
		{"check", a.Check},
		{"view", func(call context.Context) error {
			return a.ViewBarrier(call, func(Status) error { invoked.Store(true); return nil })
		}},
		{"transact", func(call context.Context) error {
			_, err := a.Transact(call, "native", func(context.Context, uint64) ([]byte, error) {
				invoked.Store(true)
				return []byte("must not prepare"), nil
			})
			return err
		}},
	} {
		call, stop := context.WithTimeout(ctx, 60*time.Millisecond)
		err := operation.call(call)
		stop()
		if !errors.Is(err, context.DeadlineExceeded) || invoked.Load() {
			t.Fatalf("%s admitted while native Apply paused: err=%v callback=%t", operation.name, err, invoked.Load())
		}
	}
	if status := a.Status(); !status.Active || status.Term != before.Term || status.Activation != before.Activation {
		t.Fatalf("paused native Apply changed serving generation: %+v", status)
	}
	unblock()
	select {
	case err := <-committed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("commit did not finish after native Apply resumed")
	}
	for range dispatchQueueCapacity + 1 {
		select {
		case err := <-barrierResults:
			if err != nil {
				t.Fatalf("real queued barrier failed after native Apply release: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("barrier futures did not join after native Apply release")
		}
	}
	if err := a.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.ViewBarrier(ctx, func(after Status) error {
		sequence, err := readNative(ctx)
		if err != nil || after.Pending || after.Applied != during.Committed || after.DomainApplied["native"] != sequence || sequence != during.Committed || after.Term != before.Term || after.Activation != before.Activation {
			t.Fatalf("native transaction and Authority prefix not aligned: status=%+v native=%d err=%v", after, sequence, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
