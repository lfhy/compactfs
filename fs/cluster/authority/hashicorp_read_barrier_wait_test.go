package authority

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

// These tests use a durable single-voter runtime and a real native bbolt DB.
// CommitIndex observes a committed log, while the explicitly paused callback
// and native marker observe completion. Upstream AppliedIndex is not used as
// an FSM-completion proof. This is local process evidence, not power-loss or
// multi-host qualification.
type hashicorpReadWaitFixture struct {
	ctx        context.Context
	cancel     context.CancelFunc
	a          *Authority
	runtime    *authorityHashiCorpRaft
	native     *bolt.DB
	directory  string
	entered    chan struct{}
	release    chan struct{}
	applied    chan struct{}
	unblockOne sync.Once
	callers    sync.WaitGroup
}

func newHashicorpReadWaitFixture(t *testing.T) *hashicorpReadWaitFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	f := &hashicorpReadWaitFixture{ctx: ctx, cancel: cancel, directory: t.TempDir(), entered: make(chan struct{}), release: make(chan struct{}), applied: make(chan struct{})}
	var err error
	f.native, err = bolt.Open(filepath.Join(f.directory, "native.db"), 0600, nil)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.native.Close() })
	if err := f.native.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket([]byte("native")); return err }); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	address := listener.Addr().String()
	cfg := hashicorpMarkerConfig(t, filepath.Join(f.directory, "authority"))
	cfg.Role, cfg.ReplicationTimeout = Leader, 10*time.Second
	cfg.Hashicorp.Bind, cfg.Hashicorp.Advertise, cfg.Hashicorp.Members[0].Address = address, address, address
	cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	// Transfer the already-owned listener directly; there is no close/rebind gap.
	cfg.Hashicorp.Transport.Listen = func(string, string) (net.Listener, error) { return listener, nil }
	f.a, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		f.cancel()
		f.unblock()
		if err := f.a.Close(); err != nil {
			t.Errorf("close HashiCorp read-wait fixture: %v", err)
		}
		f.callers.Wait()
	})
	if err := f.a.Register("native", func(_ context.Context, sequence uint64, payload []byte) error {
		close(f.entered)
		// Deliberately retain this borrowed native resource until the test
		// releases it, even when Close cancels the worker. Close must join it.
		<-f.release
		if err := f.native.Update(func(tx *bolt.Tx) error {
			bucket := tx.Bucket([]byte("native"))
			if err := bucket.Put([]byte("value"), payload); err != nil {
				return err
			}
			var raw [8]byte
			binary.BigEndian.PutUint64(raw[:], sequence)
			return bucket.Put([]byte("sequence"), raw[:])
		}); err != nil {
			return err
		}
		if err := f.native.Sync(); err != nil {
			return err
		}
		close(f.applied)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.a.RegisterWatermark("native", f.nativeSequence); err != nil {
		t.Fatal(err)
	}
	if err := f.a.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	hashicorpReadWaitUntil(t, ctx, "initial activation", func() bool { return f.a.Status().Active })
	f.runtime, err = f.a.hashicorpRuntime()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *hashicorpReadWaitFixture) unblock() { f.unblockOne.Do(func() { close(f.release) }) }

func (f *hashicorpReadWaitFixture) nativeSequence(context.Context) (uint64, error) {
	var sequence uint64
	err := f.native.View(func(tx *bolt.Tx) error {
		if raw := tx.Bucket([]byte("native")).Get([]byte("sequence")); len(raw) != 0 {
			sequence = binary.BigEndian.Uint64(raw)
		}
		return nil
	})
	return sequence, err
}

func (f *hashicorpReadWaitFixture) call(fn func() error) <-chan error {
	result := make(chan error, 1)
	f.callers.Add(1)
	go func() { defer f.callers.Done(); result <- fn() }()
	return result
}

func hashicorpReadWaitUntil(t *testing.T, ctx context.Context, what string, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		case <-ticker.C:
		}
	}
}

func hashicorpReadWaitResult(t *testing.T, ctx context.Context, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		t.Fatalf("operation did not return: %v", ctx.Err())
		return nil
	}
}

func (f *hashicorpReadWaitFixture) assertCommittedBarrierWaiting(t *testing.T, previous uint64, result <-chan error) uint64 {
	t.Helper()
	// The cancelled public Commit may trigger real reactivation, which can
	// append another Barrier. Only this new read owns the Authority gate;
	// activation does not. Keep the normal activation lifecycle, and verify
	// the complete observed new-log interval after closing the runtime.
	hashicorpReadWaitUntil(t, f.ctx, "new operation's committed Barrier", func() bool {
		select {
		case err := <-result:
			t.Fatalf("read returned before paused native Apply: %v", err)
		default:
		}
		return len(f.a.gate) == 0 && f.runtime.node.Status().Commit > previous
	})
	committed := f.runtime.node.Status().Commit
	if sequence, err := f.nativeSequence(f.ctx); err != nil || sequence != 0 {
		t.Fatalf("native FSM completed before explicit release: sequence=%d err=%v", sequence, err)
	}
	state := f.a.Status()
	if !state.Pending || state.Committed != 1 || state.Applied != 0 {
		t.Fatalf("expected durable command awaiting native completion: %+v", state)
	}
	select {
	case err := <-result:
		t.Fatalf("committed Barrier completed before paused native Apply: %v", err)
	default:
	}
	return committed
}

func (f *hashicorpReadWaitFixture) assertDurableBarrierRange(t *testing.T, first, last uint64) {
	t.Helper()
	indices := make([]uint64, 0, last-first+1)
	for index := first; index <= last; index++ {
		indices = append(indices, index)
	}
	f.assertDurableBarriers(t, indices...)
}

func (f *hashicorpReadWaitFixture) assertDurableBarriers(t *testing.T, indices ...uint64) {
	t.Helper()
	if err := f.a.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := raftstore.OpenReadOnly(filepath.Join(f.directory, "authority", hashicorpStateDirName, hashicorpStoreFileName))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, index := range indices {
		var entry raft.Log
		if err := store.GetLog(index, &entry); err != nil {
			t.Fatal(err)
		}
		if entry.Index != index || entry.Type != raft.LogBarrier || len(entry.Data) != 0 {
			t.Fatalf("observed committed index %d is not a payload-free durable Barrier: %+v", index, entry)
		}
	}
}

func TestHashiCorpReadBarrierCancelledCommitWaitsAndCloseJoinsNative(t *testing.T) {
	for _, operation := range []string{"view", "leader"} {
		t.Run(operation, func(t *testing.T) {
			f := newHashicorpReadWaitFixture(t)
			old, cancelOld := context.WithCancel(f.ctx)
			defer cancelOld()
			commit := f.call(func() error { _, err := f.a.Commit(old, "native", []byte("durable paused payload")); return err })
			select {
			case <-f.entered:
			case <-f.ctx.Done():
				t.Fatal("command did not reach native Apply")
			}
			previous := f.runtime.node.Status().Last
			cancelOld()
			if err := hashicorpReadWaitResult(t, f.ctx, commit); !errors.Is(err, context.Canceled) || !errors.Is(err, ErrIndeterminate) {
				t.Fatalf("cancelled accepted commit: %v", err)
			}
			// Prove the previous public RPC released the actual Authority gate.
			if err := f.a.acquire(f.ctx); err != nil {
				t.Fatal(err)
			}
			f.a.release()
			var callbacks atomic.Int32
			call, cancelCall := context.WithCancel(f.ctx)
			defer cancelCall()
			result := f.call(func() error {
				if operation == "leader" {
					return f.a.LeaderBarrier(call)
				}
				return f.a.ViewBarrier(call, func(Status) error { callbacks.Add(1); return f.native.Sync() })
			})
			barrier := f.assertCommittedBarrierWaiting(t, previous, result)
			cancelCall()
			if err := hashicorpReadWaitResult(t, f.ctx, result); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled read barrier: %v", err)
			}
			if callbacks.Load() != 0 {
				t.Fatal("cancelled View callback ran before native completion")
			}
			closing := f.call(f.a.Close)
			hashicorpReadWaitUntil(t, f.ctx, "Close entering Node shutdown", func() bool { return f.runtime.node.Status().State == "Closed" })
			select {
			case err := <-closing:
				t.Fatalf("Close abandoned the FSM's borrowed native DB: %v", err)
			default:
			}
			f.unblock()
			if err := hashicorpReadWaitResult(t, f.ctx, closing); err != nil {
				t.Fatal(err)
			}
			select {
			case <-f.applied:
			default:
				t.Fatal("Close returned before native Apply released its resource")
			}
			if callbacks.Load() != 0 {
				t.Fatal("cancelled View callback ran late after its caller returned")
			}
			if sequence, err := f.nativeSequence(f.ctx); err != nil || sequence != 1 {
				t.Fatalf("Close did not preserve native owner completion: sequence=%d err=%v", sequence, err)
			}
			f.assertDurableBarrierRange(t, previous+1, barrier)
		})
	}
}

func TestHashiCorpReadBarrierViewWaitsForNativeCompletion(t *testing.T) {
	f := newHashicorpReadWaitFixture(t)
	before := f.a.Status()
	entry := Entry{Sequence: before.Last + 1, Epoch: before.Epoch, Incarnation: before.Incarnation, Domain: "native", Payload: []byte("raw accepted native command"), Previous: before.HeadHash}
	entry.Hash = entryHash(entry)
	command, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	old, cancelOld := context.WithCancel(f.ctx)
	defer cancelOld()
	proposal := f.call(func() error { _, err := f.runtime.node.ProposeInTerm(old, before.Term, command); return err })
	select {
	case <-f.entered:
	case <-f.ctx.Done():
		t.Fatal("raw accepted command did not reach native Apply")
	}
	previous := f.runtime.node.Status().Last
	cancelOld()
	if err := hashicorpReadWaitResult(t, f.ctx, proposal); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled raw proposal: %v", err)
	}
	// A valid raw command isolates View's FIFO completion from the Authority
	// Transact cancellation policy that clears activation until reactivation.
	var callbacks atomic.Int32
	view := f.call(func() error {
		return f.a.ViewBarrier(f.ctx, func(state Status) error {
			callbacks.Add(1)
			sequence, err := f.nativeSequence(f.ctx)
			if err != nil {
				return err
			}
			if state.Pending || state.Applied != 1 || state.DomainApplied["native"] != sequence || sequence != 1 {
				t.Errorf("view observed incomplete native prefix: state=%+v native=%d", state, sequence)
			}
			return f.native.Sync()
		})
	})
	barrier := f.assertCommittedBarrierWaiting(t, previous, view)
	if callbacks.Load() != 0 {
		t.Fatal("View ran after Barrier commit but before native Apply completed")
	}
	f.unblock()
	if err := hashicorpReadWaitResult(t, f.ctx, view); err != nil {
		t.Fatal(err)
	}
	if callbacks.Load() != 1 {
		t.Fatalf("view callback count=%d, want exactly one", callbacks.Load())
	}
	if state := f.a.Status(); state.Last != 1 || state.Applied != 1 {
		t.Fatalf("payload-free View consumed an application sequence: %+v", state)
	}
	f.assertDurableBarrierRange(t, previous+1, barrier)
}

func TestHashiCorpReadBarrierViewIsOnePayloadFreeLogAndPropagatesNativeSyncError(t *testing.T) {
	f := newHashicorpReadWaitFixture(t)
	before := f.a.Status()
	previous := f.runtime.node.Status().Last
	var callbacks int
	if err := f.a.ViewBarrier(f.ctx, func(Status) error { callbacks++; return f.native.Sync() }); err != nil {
		t.Fatal(err)
	}
	if after := f.a.Status(); after.Last != before.Last || after.Committed != before.Committed || after.Applied != before.Applied || after.HeadHash != before.HeadHash || !reflect.DeepEqual(after.DomainApplied, before.DomainApplied) {
		t.Fatalf("View changed the application journal: before=%+v after=%+v", before, after)
	}
	if after := f.runtime.node.Status(); after.Last != previous+1 || after.Commit != previous+1 {
		t.Fatalf("one successful View should append exactly one Barrier: previous=%d after=%+v", previous, after)
	}
	// Close the actual native DB to test propagation of a closed-resource Sync
	// error. This is not evidence of injected fdatasync failure or power loss.
	if err := f.native.Close(); err != nil {
		t.Fatal(err)
	}
	var syncErr error
	err := f.a.ViewBarrier(f.ctx, func(Status) error { callbacks++; syncErr = f.native.Sync(); return syncErr })
	if syncErr == nil || !errors.Is(err, syncErr) || callbacks != 2 {
		t.Fatalf("native Sync error was hidden or callback skipped: sync=%v view=%v callbacks=%d", syncErr, err, callbacks)
	}
	if after := f.runtime.node.Status(); after.Last != previous+2 || after.Commit != previous+2 {
		t.Fatalf("failed callback should still have exactly its fresh Barrier: previous=%d after=%+v", previous, after)
	}
	f.assertDurableBarriers(t, previous+1, previous+2)
}
