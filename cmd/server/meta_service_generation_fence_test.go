package server

import (
	"context"
	"errors"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

// A replicated fence is only useful if the exact admission wired into the
// product Meta generation refuses a real Authority commit that was ordered
// after the begin. This runs one real weighted Authority process image and a
// fresh quorum barrier; it is not a multi-host claim.
func TestReplicatedDeletionFenceRefusesRealTransactPrepare(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	root := t.TempDir()
	a, err := cm.Open(cm.Config{
		Directory: filepath.Join(root, "authority"),
		ClusterID: "fence-cluster", NodeID: "meta-1", PeerNodeID: "raft:fence-cluster",
		Incarnation: "inc-1", Epoch: 1, Role: cm.Follower, Weighted: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.Register("namespace", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	consensus := raft.Config{
		Directory: filepath.Join(root, "raft"), ClusterID: "fence-cluster", NodeID: "meta-1",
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
	generation := metaServiceGeneration{authority: a, expected: a.Status()}
	if err := generation.Admit(ctx); err != nil {
		t.Fatalf("unfenced generation admission: %v", err)
	}
	commit := func(call context.Context) error {
		_, err := a.Transact(call, "namespace", func(call context.Context, _ uint64) ([]byte, error) {
			if err := generation.Admit(call); err != nil {
				return nil, err
			}
			return []byte("publication"), nil
		})
		return err
	}
	if err := commit(ctx); err != nil {
		t.Fatalf("unfenced Transact: %v", err)
	}
	// Hold one prepare after its admission check but before it returns its
	// payload. The Authority gate must make BeginDeletionFence wait for that
	// ordered publication, otherwise a begin could slip between check and
	// proposal.
	entered := make(chan struct{})
	release := make(chan struct{})
	ordered := make(chan error, 1)
	go func() {
		_, err := a.Transact(ctx, "namespace", func(call context.Context, _ uint64) ([]byte, error) {
			if err := generation.Admit(call); err != nil {
				return nil, err
			}
			close(entered)
			select {
			case <-release:
			case <-call.Done():
			}
			return []byte("ordered before begin"), nil
		})
		ordered <- err
	}()
	<-entered
	began := make(chan fenceBeginResult, 1)
	go func() {
		f, err := a.BeginDeletionFence(ctx, time.Millisecond)
		began <- fenceBeginResult{fence: f, err: err}
	}()
	select {
	case result := <-began:
		t.Fatalf("begin overtook an in-flight Authority prepare: %+v", result)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-ordered; err != nil {
		t.Fatalf("publication ordered before begin was refused: %v", err)
	}
	result := <-began
	if result.err != nil {
		t.Fatal(result.err)
	}
	fence := result.fence
	if err := commit(ctx); !errors.Is(err, syscall.EBUSY) || !errors.Is(err, cm.ErrDeletionFenceActive) {
		t.Fatalf("publication ordered after the fence was admitted: %v", err)
	}
	if err := generation.AdmitSweep(ctx); err != nil {
		t.Fatalf("the owning generation lost its sweep admission: %v", err)
	}
	if err := generation.Gate(ctx); err != nil {
		t.Fatalf("the fence turned quorum health into an outage: %v", err)
	}
	if err := a.EndDeletionFence(ctx, fence.ID, fence.Epoch); err != nil {
		t.Fatal(err)
	}
	if current, ok := a.DeletionFenceState(); ok {
		t.Fatalf("exact end left the fence active: %+v", current)
	}
	if err := commit(ctx); err != nil {
		t.Fatalf("publication after the exact end: %v", err)
	}
}

type fenceBeginResult struct {
	fence cm.DeletionFence
	err   error
}
