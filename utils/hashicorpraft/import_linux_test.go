//go:build linux

package hashicorpraft

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func TestPrepareFreshStaticSnapshotRestoresBeforeServing(t *testing.T) {
	dir := t.TempDir()
	addr := testTCPAddr(t)
	payload := []byte("CPFSAIM1-test-image")
	spec := FreshSnapshotSpec{
		Dir: dir,
		Identity: IdentitySpec{
			ClusterID: "import-cluster", NodeID: "node-1", PeerNodeID: "raft:import-cluster",
			Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-1", Generation: 1,
			Members: []Member{{ID: "node-1", Address: addr}},
		},
		Payload: payload,
	}
	result, err := PrepareFreshStaticSnapshot(spec)
	if err != nil {
		t.Fatal(err)
	}
	if result.SnapshotIndex != FreshSnapshotIndex || result.SnapshotTerm != FreshSnapshotTerm {
		t.Fatalf("import baseline=%+v", result)
	}

	restored := make(chan struct {
		meta    SnapshotMeta
		payload []byte
	}, 1)
	node, err := Open(Options{
		Dir: dir, ClusterID: spec.Identity.ClusterID, NodeID: spec.Identity.NodeID,
		PeerNodeID: spec.Identity.PeerNodeID, Incarnation: spec.Identity.Incarnation,
		Epoch: spec.Identity.Epoch, GroupID: spec.Identity.GroupID, Generation: spec.Identity.Generation,
		Bind: addr, Advertise: addr, Members: spec.Identity.Members,
		MaxSnapshotBytes: 1 << 20, HeartbeatTimeout: 100 * time.Millisecond,
		ElectionTimeout: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	if err := node.Start(context.Background(), Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return payload, nil },
		Restore: func(_ context.Context, meta SnapshotMeta, got []byte) error {
			restored <- struct {
				meta    SnapshotMeta
				payload []byte
			}{meta: meta, payload: append([]byte(nil), got...)}
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-restored:
		if got.meta.AppliedIndex != FreshSnapshotIndex || got.meta.AppliedTerm != FreshSnapshotTerm ||
			got.meta.NodeID != spec.Identity.NodeID || !bytes.Equal(got.payload, payload) {
			t.Fatalf("restored snapshot=%+v payload=%q", got.meta, got.payload)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fresh imported snapshot was not restored")
	}
	deadline := time.Now().Add(10 * time.Second)
	for node.Status().State != "Leader" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if node.Status().State != "Leader" {
		t.Fatalf("fresh imported target did not elect: %+v", node.Status())
	}
	proposal, err := node.Propose(context.Background(), []byte("after-import"))
	if err != nil {
		t.Fatal(err)
	}
	if proposal.Index <= FreshSnapshotIndex {
		t.Fatalf("first post-import proposal index=%d, must follow snapshot index %d", proposal.Index, FreshSnapshotIndex)
	}
	if _, err := PrepareFreshStaticSnapshot(spec); !errors.Is(err, ErrSnapshotImport) {
		t.Fatalf("second import err=%v, want ErrSnapshotImport", err)
	}
}
