package hashicorpraft

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/hashicorp/raft"
)

func snapshotProducerFixture(t *testing.T) (Identity, []Member, map[string]string) {
	t.Helper()
	members := []Member{{ID: "receiver", Address: "127.0.0.1:24111"}, {ID: "producer", Address: "127.0.0.1:24112"}}
	identity, err := identityFromSpec(IdentitySpec{ClusterID: "cluster", NodeID: "receiver", PeerNodeID: "peer:receiver", Incarnation: "incarnation",
		Epoch: 7, GroupID: "group", Generation: 3, Members: members})
	if err != nil {
		t.Fatal(err)
	}
	return identity, members, map[string]string{"receiver": "peer:receiver", "producer": "peer:producer"}
}

func TestSnapshotProducerBindingsValidateBeforePublicationAndRestore(t *testing.T) {
	identity, members, peers := snapshotProducerFixture(t)
	base := snapshotMetaForIdentity(identity, "producer", 12, 4)
	base.PeerNodeID = peers[base.NodeID]
	for _, name := range []string{"matching", "unknown-producer", "mapped-wrong-peer", "foreign-group", "foreign-config", "nil-legacy-same-peer", "nil-legacy-different-peer"} {
		t.Run(name, func(t *testing.T) {
			meta := base
			binding := peers
			wantError := true
			switch name {
			case "matching":
				wantError = false
			case "unknown-producer":
				meta.NodeID = "unknown"
			case "mapped-wrong-peer":
				meta.PeerNodeID = identity.PeerNodeID
			case "foreign-group":
				meta.GroupID = "foreign"
			case "foreign-config":
				meta.ConfigurationSHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
			case "nil-legacy-same-peer":
				binding = nil
				meta.PeerNodeID = identity.PeerNodeID
				wantError = false
			case "nil-legacy-different-peer":
				binding = nil
			}
			calls := 0
			fsm := newCallbackFSM(identity, Hooks{Restore: func(context.Context, SnapshotMeta, []byte) error { calls++; return nil }}, context.Background(), 1024)
			fsm.snapshotPeerNodeIDs = binding
			payload, err := encodeSnapshot(meta, []byte("original-opaque-image"))
			if err != nil {
				t.Fatal(err)
			}
			delegate, err := raft.NewFileSnapshotStore(t.TempDir(), 2, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			store := newCallbackSnapshotStore(delegate, fsm)
			_, transport := raft.NewInmemTransport("receiver")
			defer transport.Close()
			sink, err := store.Create(1, meta.AppliedIndex, meta.AppliedTerm, raftConfiguration(members), 1, transport)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sink.Write(payload); err != nil {
				t.Fatal(err)
			}
			publishErr := sink.Close()
			restoreErr := fsm.Restore(io.NopCloser(bytes.NewReader(payload)))
			if wantError {
				if !errors.Is(publishErr, ErrSnapshotIdentity) || !errors.Is(restoreErr, ErrSnapshotIdentity) || calls != 0 {
					t.Fatalf("invalid producer reached boundary: publish=%v restore=%v calls=%d", publishErr, restoreErr, calls)
				}
				images, err := delegate.List()
				if err != nil || len(images) != 0 {
					t.Fatalf("invalid snapshot published: %d %v", len(images), err)
				}
				return
			}
			if publishErr != nil || restoreErr != nil || calls != 1 {
				t.Fatalf("valid producer failed: publish=%v restore=%v calls=%d", publishErr, restoreErr, calls)
			}
			_, reader, err := store.Open(sink.ID())
			if err != nil {
				t.Fatal("durable producer snapshot cannot reopen", err)
			}
			got, err := io.ReadAll(reader)
			closeErr := reader.Close()
			if err != nil || closeErr != nil || !bytes.Equal(got, payload) {
				t.Fatal("producer envelope changed on disk", err, closeErr)
			}
		})
	}
}

func TestSnapshotProducerOptionsRejectIncompleteMapAndOwnInput(t *testing.T) {
	identity, members, peers := snapshotProducerFixture(t)
	base := Options{Dir: t.TempDir(), ClusterID: identity.ClusterID, NodeID: identity.NodeID, PeerNodeID: identity.PeerNodeID,
		Incarnation: identity.Incarnation, Epoch: identity.Epoch, GroupID: identity.GroupID, Generation: identity.Generation,
		Bind: members[0].Address, Members: members, SnapshotPeerNodeIDs: peers}
	for _, name := range []string{"empty", "missing", "extra", "empty-peer", "wrong-local", "node-equals-peer", "duplicate-peer"} {
		t.Run(name, func(t *testing.T) {
			candidate := base
			candidate.Dir = t.TempDir()
			candidate.SnapshotPeerNodeIDs = map[string]string{}
			for node, peer := range peers {
				candidate.SnapshotPeerNodeIDs[node] = peer
			}
			switch name {
			case "empty":
				clear(candidate.SnapshotPeerNodeIDs)
			case "missing":
				delete(candidate.SnapshotPeerNodeIDs, "producer")
			case "extra":
				candidate.SnapshotPeerNodeIDs["unknown"] = "peer:unknown"
			case "empty-peer":
				candidate.SnapshotPeerNodeIDs["producer"] = ""
			case "wrong-local":
				candidate.SnapshotPeerNodeIDs["receiver"] = "other"
			case "node-equals-peer":
				candidate.SnapshotPeerNodeIDs["producer"] = "producer"
			case "duplicate-peer":
				candidate.SnapshotPeerNodeIDs["receiver"] = candidate.SnapshotPeerNodeIDs["producer"]
			}
			if _, err := Open(candidate); !errors.Is(err, ErrIdentity) {
				t.Fatalf("invalid producer map accepted: %v", err)
			}
			if _, err := os.Lstat(filepath.Join(candidate.Dir, identityFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("invalid map published identity", err)
			}
		})
	}
	node, err := Open(base)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	peers["producer"] = "caller-mutated"
	members[1] = Member{ID: "caller-mutated", Address: "127.0.0.1:9"}
	if node.opts.SnapshotPeerNodeIDs["producer"] != "peer:producer" || node.opts.Members[1].ID != "producer" {
		t.Fatal("Open retained caller-owned producer map or members")
	}
	if node.Identity() != identity {
		t.Fatal("producer map changed the local persisted identity")
	}
}
