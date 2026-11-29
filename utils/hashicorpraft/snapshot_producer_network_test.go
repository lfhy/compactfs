package hashicorpraft

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// Exercise the real authenticated InstallSnapshot RPC, not only the local
// decoder. A test-owned leader sends a valid group/TLS request carrying an
// invalid envelope. The receiver must reject before publication/native Restore
// and remain able to commit a fresh quorum command afterwards.
func TestSnapshotProducerBindingsRejectLiveInstallSnapshot(t *testing.T) {
	ca := newTestAuthority(t)
	cert0, pin0 := ca.issue(t, "producer-0")
	cert1, pin1 := ca.issue(t, "producer-1")
	listeners := []*net.TCPListener{transportFactoryListener(t), transportFactoryListener(t)}
	members := []Member{{ID: "producer-0", Address: listeners[0].Addr().String()}, {ID: "producer-1", Address: listeners[1].Addr().String()}}
	peers := map[string]string{"producer-0": "peer:producer-0", "producer-1": "peer:producer-1"}
	pins := map[string]string{"producer-0": pin0, "producer-1": pin1}
	certificates := []tls.Certificate{cert0, cert1}
	nodes := make([]*Node, len(members))
	var restores [2]atomic.Int64
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for i, member := range members {
		index := i
		secure := secureConfig(t, ca, certificates[i], pins)
		secure.Listen = func(string, string) (net.Listener, error) { return listeners[index], nil }
		node, err := Open(Options{Dir: t.TempDir(), ClusterID: "live-snapshot", NodeID: member.ID, PeerNodeID: peers[member.ID],
			Incarnation: "incarnation", Epoch: 7, GroupID: "live-group", Generation: 3, Bind: member.Address, Members: members,
			SnapshotPeerNodeIDs: peers, SecureTransport: secure, HeartbeatTimeout: 100 * time.Millisecond,
			ElectionTimeout: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = node
		defer node.Close()
		if err := node.Start(ctx, Hooks{Apply: func(context.Context, *raft.Log) any { return nil },
			Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
			Restore: func(context.Context, SnapshotMeta, []byte) error { restores[index].Add(1); return nil }}); err != nil {
			t.Fatal(err)
		}
	}
	var leader, receiver *Node
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, node := range nodes {
			if node.Status().State == "Leader" {
				leader, receiver = node, nodes[1-i]
			}
		}
		if leader != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		t.Fatal("real TLS pair did not elect a leader")
	}
	if err := leader.ReadBarrier(ctx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"unknown-producer", "mapped-wrong-peer", "foreign-group"} {
		t.Run(name, func(t *testing.T) {
			term := leader.Status().Term
			meta := snapshotMetaForIdentity(leader.identity, leader.identity.NodeID, leader.Status().Last+100, term)
			switch name {
			case "unknown-producer":
				meta.NodeID = "unknown"
			case "mapped-wrong-peer":
				meta.PeerNodeID = receiver.identity.PeerNodeID
			case "foreign-group":
				meta.GroupID = "foreign-group"
			}
			encoded, err := encodeSnapshot(meta, []byte("must-not-reach-native"))
			if err != nil {
				t.Fatal(err)
			}
			request := &raft.InstallSnapshotRequest{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax,
				ID: []byte(leader.identity.NodeID), Addr: []byte(leader.opts.Advertise)}, SnapshotVersion: 1, Term: term,
				LastLogIndex: meta.AppliedIndex, LastLogTerm: meta.AppliedTerm, Configuration: raft.EncodeConfiguration(raftConfiguration(members)),
				ConfigurationIndex: 1, Size: int64(len(encoded))}
			var response raft.InstallSnapshotResponse
			err = leader.trans.InstallSnapshot(raft.ServerID(receiver.identity.NodeID), raft.ServerAddress(receiver.opts.Advertise), request, &response, bytes.NewReader(encoded))
			if err == nil || !strings.Contains(err.Error(), ErrSnapshotIdentity.Error()) || response.Success {
				t.Fatalf("live snapshot rejection was not bound to identity validator: response=%+v err=%v", response, err)
			}
			if restores[0].Load() != 0 || restores[1].Load() != 0 {
				t.Fatal("invalid live snapshot reached native callback")
			}
			images, listErr := receiver.fsmSnapshotFiles()
			if listErr != nil || images != 0 {
				t.Fatalf("invalid live snapshot published: count=%d err=%v", images, listErr)
			}
			if _, err := leader.Propose(ctx, []byte("after-"+name)); err != nil {
				t.Fatal("receiver lost quorum service after rejection", err)
			}
			t.Logf("authenticated RPC rejected before publication: %s", err)
		})
	}
}

func (n *Node) fsmSnapshotFiles() (int, error) {
	store, err := raft.NewFileSnapshotStore(filepath.Join(n.opts.Dir, snapshotsDirName), n.opts.RetainSnapshots, io.Discard)
	if err != nil {
		return 0, err
	}
	images, err := store.List()
	return len(images), err
}
