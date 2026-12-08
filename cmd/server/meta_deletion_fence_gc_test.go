package server

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

func openFreezeTestAuthority(t *testing.T) *cm.Authority {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	a, err := cm.Open(cm.Config{
		Directory: filepath.Join(root, "authority"),
		ClusterID: "freeze-cluster", NodeID: "meta-1", PeerNodeID: "raft:freeze-cluster",
		Incarnation: "inc-1", Epoch: 1, Role: cm.Follower, Weighted: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if err := a.Register("namespace", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	consensus := raft.Config{
		Directory: filepath.Join(root, "raft"), ClusterID: "freeze-cluster", NodeID: "meta-1",
		Members:         []raft.Member{{ID: "meta-1", Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(consensus); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(ctx, consensus, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	return a
}

func freezeTestCommit(a *cm.Authority, generation metaServiceGeneration, ctx context.Context) error {
	_, err := a.Transact(ctx, "namespace", func(call context.Context, _ uint64) ([]byte, error) {
		if err := generation.Admit(call); err != nil {
			return nil, err
		}
		return []byte("publication"), nil
	})
	return err
}

func TestFreezeWithDeletionFenceOrdersQuiesceAndExactEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	a := openFreezeTestAuthority(t)
	generation := metaServiceGeneration{authority: a, expected: a.Status()}
	if err := freezeTestCommit(a, generation, ctx); err != nil {
		t.Fatalf("unfenced publication: %v", err)
	}
	quiesced := false
	freeze := freezeWithDeletionFence(a, time.Millisecond, func(call context.Context, fn func() error) error {
		fence, active := a.DeletionFenceState()
		if !active || fence.Epoch == 0 {
			t.Fatal("local quiesce ran without the replicated fence")
		}
		if err := freezeTestCommit(a, generation, call); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("publication inside the freeze was not refused: %v", err)
		}
		if err := fn(); err != nil {
			return err
		}
		quiesced = true
		return nil
	})
	if err := freeze(ctx, func() error { return nil }); err != nil {
		t.Fatalf("freeze: %v", err)
	}
	if !quiesced {
		t.Fatal("sweep callback did not run")
	}
	if _, ok := a.DeletionFenceState(); ok {
		t.Fatal("successful freeze did not clear the exact fence")
	}
	if err := freezeTestCommit(a, generation, ctx); err != nil {
		t.Fatalf("publication did not resume after the exact end: %v", err)
	}
}

func TestFreezeWithDeletionFenceEndsAfterSweepFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	a := openFreezeTestAuthority(t)
	generation := metaServiceGeneration{authority: a, expected: a.Status()}
	sweepErr := errors.New("inventory delete failed")
	freeze := freezeWithDeletionFence(a, time.Millisecond, func(context.Context, func() error) error {
		return errors.Join(sweepErr, errors.New("partial sweep"))
	})
	if err := freeze(ctx, func() error { return nil }); err == nil || !strings.Contains(err.Error(), sweepErr.Error()) {
		t.Fatalf("sweep failure was not returned: %v", err)
	}
	if _, ok := a.DeletionFenceState(); ok {
		t.Fatal("failed sweep left the fence active without an End failure")
	}
	if err := freezeTestCommit(a, generation, ctx); err != nil {
		t.Fatalf("publication did not resume after a failed sweep: %v", err)
	}
}

func TestFreezeWithDeletionFenceEndsAfterQuiesceFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	a := openFreezeTestAuthority(t)
	quiesceErr := errors.New("durable in-flight write must drain")
	freeze := freezeWithDeletionFence(a, time.Millisecond, func(context.Context, func() error) error {
		return quiesceErr
	})
	if err := freeze(ctx, func() error { return nil }); !errors.Is(err, quiesceErr) {
		t.Fatalf("quiesce failure was not returned: %v", err)
	}
	if _, ok := a.DeletionFenceState(); ok {
		t.Fatal("quiesce failure left the fence active")
	}
}

// TestDeletionFenceEndDoesNotRetryAfterLeaderLoss pins the cleanup budget.
// A replica that lost the leader role cannot propose the end; treating that
// state as a transient cut keeps the GC RPC handler alive for the full cleanup
// deadline and serializes graceful shutdown behind it.
func TestDeletionFenceEndDoesNotRetryAfterLeaderLoss(t *testing.T) {
	f := newMetaGateNetwork(t)
	leader, follower := f.nodes["a"], f.nodes["b"]
	if leader.Status().Role != cm.Leader || follower.Status().Role == cm.Leader {
		t.Fatalf("unexpected roles leader=%s follower=%s", leader.Status().Role, follower.Status().Role)
	}
	fence, err := leader.BeginDeletionFence(f.ctx, time.Minute)
	if err != nil {
		t.Fatalf("begin fence: %v", err)
	}
	endCtx, stop := context.WithTimeout(f.ctx, 5*time.Second)
	defer stop()
	start := time.Now()
	err = endDeletionFenceWithRetry(endCtx, follower, fence)
	elapsed := time.Since(start)
	if !errors.Is(err, cm.ErrNotLeader) {
		t.Fatalf("follower end err = %v, want ErrNotLeader", err)
	}
	if elapsed > time.Second {
		t.Fatalf("follower end retried for %v instead of failing closed", elapsed)
	}
	if current, ok := leader.DeletionFenceState(); !ok || current.ID != fence.ID || current.Epoch != fence.Epoch {
		t.Fatalf("follower end released the leader fence: %+v active=%t", current, ok)
	}
	if err := leader.EndDeletionFence(f.ctx, fence.ID, fence.Epoch); err != nil {
		t.Fatalf("leader exact end: %v", err)
	}
	if _, ok := leader.DeletionFenceState(); ok {
		t.Fatal("leader exact end did not clear the fence")
	}
}
