//go:build linux

package hashicorpraft

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func TestPrepareFreshStaticSnapshotRestoresBeforeServing(t *testing.T) {
	dir := t.TempDir()
	addr := testTCPAddr(t)
	payload := []byte("CPFSAIM1-test-image")
	digest := sha256.Sum256(payload)
	spec := FreshSnapshotSpec{
		Dir: dir,
		Identity: IdentitySpec{
			ClusterID: "import-cluster", NodeID: "node-1", PeerNodeID: "raft:import-cluster",
			Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-1", Generation: 1,
			Members: []Member{{ID: "node-1", Address: addr}},
		},
		Payload:       payload,
		PayloadSHA256: hex.EncodeToString(digest[:]),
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

func TestPrepareFreshStaticSnapshotRejectsPayloadDigestBeforePublishing(t *testing.T) {
	payload := []byte("CPFSAIM1-digest-image")
	addr := testTCPAddr(t)
	identity := IdentitySpec{
		ClusterID: "digest-cluster", NodeID: "node-1", PeerNodeID: "raft:digest-cluster",
		Incarnation: "incarnation-1", Epoch: 7, GroupID: "digest-group", Generation: 1,
		Members: []Member{{ID: "node-1", Address: addr}},
	}
	actual := sha256.Sum256(payload)
	for _, digest := range []string{
		strings.Repeat("0", sha256.Size*2),
		strings.ToUpper(hex.EncodeToString(actual[:])),
	} {
		dir := t.TempDir()
		_, err := PrepareFreshStaticSnapshot(FreshSnapshotSpec{Dir: dir, Identity: identity, Payload: payload, PayloadSHA256: digest})
		if !errors.Is(err, ErrSnapshotImport) {
			t.Fatalf("digest %q err=%v, want ErrSnapshotImport", digest, err)
		}
		entries, readErr := os.ReadDir(dir)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if len(entries) != 0 {
			t.Fatalf("digest rejection published staging files: %v", entries)
		}
	}
}

func TestPrepareFreshStaticSnapshotThreeMemberGroup(t *testing.T) {
	const memberCount = 3
	addresses := make([]string, memberCount)
	members := make([]Member, memberCount)
	for i := range members {
		addresses[i] = testTCPAddr(t)
		members[i] = Member{ID: "node-" + strconv.Itoa(i+1), Address: addresses[i]}
	}
	payload := []byte("CPFSAIM1-three-member-image")
	nodes := make([]*Node, 0, memberCount)
	defer func() {
		for _, node := range nodes {
			_ = node.Close()
		}
	}()
	for i, member := range members {
		dir := t.TempDir()
		identity := IdentitySpec{
			ClusterID: "import-three", NodeID: member.ID, PeerNodeID: "raft:" + member.ID,
			Incarnation: "incarnation-1", Epoch: 7, GroupID: "group-three", Generation: 1,
			Members: members,
		}
		if _, err := PrepareFreshStaticSnapshot(FreshSnapshotSpec{Dir: dir, Identity: identity, Payload: payload}); err != nil {
			t.Fatalf("member %d prepare: %v", i, err)
		}
		node, err := Open(Options{
			Dir: dir, ClusterID: identity.ClusterID, NodeID: identity.NodeID, PeerNodeID: identity.PeerNodeID,
			Incarnation: identity.Incarnation, Epoch: identity.Epoch, GroupID: identity.GroupID,
			Generation: identity.Generation, Bind: member.Address, Advertise: member.Address,
			Members: members, HeartbeatTimeout: 100 * time.Millisecond, ElectionTimeout: 300 * time.Millisecond,
			LeaderLease: 50 * time.Millisecond, MaxSnapshotBytes: 1 << 20,
		})
		if err != nil {
			t.Fatalf("member %d open: %v", i, err)
		}
		nodes = append(nodes, node)
		if err := node.Start(context.Background(), Hooks{
			Apply:   func(context.Context, *raft.Log) any { return nil },
			Capture: func(context.Context) ([]byte, error) { return payload, nil },
			Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
		}); err != nil {
			t.Fatalf("member %d start: %v", i, err)
		}
	}
	deadline := time.Now().Add(15 * time.Second)
	var leader *Node
	for time.Now().Before(deadline) {
		leaders := 0
		for _, node := range nodes {
			if node.Status().State == "Leader" {
				leaders++
				leader = node
			}
		}
		if leaders == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leader == nil || leader.Status().State != "Leader" {
		statuses := make([]Status, len(nodes))
		for i, node := range nodes {
			statuses[i] = node.Status()
		}
		t.Fatalf("three imported members did not elect one leader: %+v", statuses)
	}
	proposal, err := leader.Propose(context.Background(), []byte("three-member-command"))
	if err != nil {
		t.Fatal(err)
	}
	if proposal.Index <= FreshSnapshotIndex {
		t.Fatalf("proposal index=%d did not advance past fresh snapshot", proposal.Index)
	}
}
