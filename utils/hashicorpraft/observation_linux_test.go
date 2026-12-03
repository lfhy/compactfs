//go:build linux

package hashicorpraft

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

var observeNodeLimits = raftstore.ObservationLimits{Records: 1024, Bytes: 4 << 20}

func observationTestNode(t *testing.T) *Node {
	t.Helper()
	n := proposalTestNode(t, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return []byte("fixture"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	})
	t.Cleanup(func() {
		if err := n.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := n.ReadBarrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestObserveStoreBindsIdentityAndSeesOriginalBarrierRecords(t *testing.T) {
	n := observationTestNode(t)
	before, err := n.ObserveStore(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	if before.Version != 1 || before.Identity != n.identity || before.Store.Version != raftstore.ObservationVersion || len(before.SHA256) != 64 {
		t.Fatalf("unbound=%+v", before)
	}
	if err := n.ReadBarrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	after, err := n.ObserveStore(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	if after.SHA256 == before.SHA256 || after.Identity != before.Identity || len(after.Store.Logs) != len(before.Store.Logs)+1 {
		t.Fatalf("barrier not observed: before=%+v after=%+v", before, after)
	}
	if !reflect.DeepEqual(after.Store.Logs[:len(before.Store.Logs)], before.Store.Logs) || after.Store.Logs[len(after.Store.Logs)-1].Type != raft.LogBarrier {
		t.Fatal("original prefix/barrier types lost")
	}
	if before.Store.Logs[0].Type != raft.LogConfiguration {
		t.Fatal("actual bootstrap configuration missing")
	}
	before.Store.Logs[0].Data[0] ^= 1
	owned, err := n.ObserveStore(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(owned, after) {
		t.Fatal("caller changed durable observation")
	}
}

func TestObserveStoreRejectsForeignHistoricalConfiguration(t *testing.T) {
	n := observationTestNode(t)
	configuration := raft.Configuration{Servers: []raft.Server{{Suffrage: raft.Voter, ID: "foreign", Address: "127.0.0.1:1"}}}
	before, err := n.ObserveStore(t.Context(), observeNodeLimits)
	if err != nil {
		t.Fatal(err)
	}
	first := before.Store.Logs[0]
	first.Data = raft.EncodeConfiguration(configuration)
	last := before.Store.Logs[len(before.Store.Logs)-1]
	latest := &raft.Log{Index: last.Index + 1, Term: last.Term, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(raftConfiguration(n.opts.Members))}
	// This test owns the live singleton and deliberately bypasses the normal
	// static-write validator. No new proposal or product process runs afterward.
	if err := n.store.StoreLogs([]*raft.Log{&first, latest}); err != nil {
		t.Fatal(err)
	}
	got, err := n.ObserveStore(t.Context(), observeNodeLimits)
	if !errors.Is(err, ErrConfiguration) || !reflect.DeepEqual(got, StoreObservation{}) {
		t.Fatalf("foreign historical config accepted: %+v %v", got, err)
	}
}

func TestObserveStoreLifecycleAndPoison(t *testing.T) {
	address := "127.0.0.1:24001"
	n, err := Open(Options{Dir: filepath.Join(t.TempDir()), ClusterID: "observe", NodeID: "node", PeerNodeID: "raft:observe", Incarnation: "generation", Epoch: 1, GroupID: "group", Generation: 1, Bind: address, Members: []Member{{ID: "node", Address: address}}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := n.ObserveStore(t.Context(), observeNodeLimits); !errors.Is(err, ErrNotStarted) || !reflect.DeepEqual(got, StoreObservation{}) {
		t.Fatalf("unstarted %+v %v", got, err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := n.ObserveStore(t.Context(), observeNodeLimits); !errors.Is(err, ErrClosed) || !reflect.DeepEqual(got, StoreObservation{}) {
		t.Fatalf("closed %+v %v", got, err)
	}
	n = observationTestNode(t)
	if got, err := n.ObserveStore(nil, observeNodeLimits); err == nil || !reflect.DeepEqual(got, StoreObservation{}) {
		t.Fatalf("nil ctx %+v %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := n.ObserveStore(ctx, observeNodeLimits); !errors.Is(err, context.Canceled) || !reflect.DeepEqual(got, StoreObservation{}) {
		t.Fatalf("cancel %+v %v", got, err)
	}
	poison := errors.New("test-owned poisoned FSM")
	n.fsm.poison(poison)
	if got, err := n.ObserveStore(t.Context(), observeNodeLimits); !errors.Is(err, ErrFSMPoisoned) || !errors.Is(err, poison) || !reflect.DeepEqual(got, StoreObservation{}) {
		t.Fatalf("poison %+v %v", got, err)
	}
}

type pausedObservationContext struct {
	guard *sync.Mutex
	context.Context
	db      *bolt.DB
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (c *pausedObservationContext) Err() error {
	// Exclude an unrelated engine read observed before this operation owns
	// the lifecycle guard; it must not trigger the controlled pause early.
	if c.guard.TryLock() {
		c.guard.Unlock()
		return c.Context.Err()
	}
	if c.db.Stats().OpenTxN > 0 {
		c.once.Do(func() { close(c.entered); <-c.release })
	}
	return c.Context.Err()
}

func TestObserveStoreRetainsHandleUntilConcurrentShutdown(t *testing.T) {
	n := observationTestNode(t)
	ctx := &pausedObservationContext{Context: t.Context(), guard: &n.startMu, db: n.store.DB(), entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(ctx.release) }) }
	defer release()
	observed := make(chan error, 1)
	go func() {
		out, err := n.ObserveStore(ctx, observeNodeLimits)
		if err == nil && out.Identity != n.identity {
			err = errors.New("identity changed")
		}
		observed <- err
	}()
	select {
	case <-ctx.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("read transaction not entered")
	}
	stopped := make(chan error, 1)
	go func() { stopped <- n.Shutdown(context.Background()) }()
	select {
	case err := <-stopped:
		t.Fatalf("Shutdown passed an owned observation: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	release()
	select {
	case err := <-observed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("observation failed to finish")
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown failed to join")
	}
	if got, err := n.ObserveStore(t.Context(), observeNodeLimits); !errors.Is(err, ErrClosed) || !reflect.DeepEqual(got, StoreObservation{}) {
		t.Fatalf("after shutdown %+v %v", got, err)
	}
}
