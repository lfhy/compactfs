package authority_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils/raft"
)

// Reuse the authenticated HTTP transport/fault fixture, but open genuinely
// empty native databases and a new group/signing generation after the restore.
func startGenesisAuthority(t *testing.T, f *weightedAuthorityCluster, id string, journal []byte) {
	t.Helper()
	dir := filepath.Join(f.root, id)
	a, err := cm.Open(cm.Config{Directory: filepath.Join(dir, "authority"), ClusterID: "weighted-authority", NodeID: id, PeerNodeID: "raft:restored-group", Incarnation: "restored-generation", Epoch: 5, Role: cm.Follower, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	base, err := meta.OpenBolt(filepath.Join(dir, "namespace.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	fault := &weightedFaultEngine{Engine: base}
	engine, err := replica.NewEngine(fault, a, "namespace")
	if err != nil {
		_ = base.Close()
		_ = a.Close()
		t.Fatal(err)
	}
	data, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	placement, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(dir, "placement.db"), Client: data, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Register("placement", placement.Apply); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark("placement", placement.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	placement.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := a.Transact(ctx, "placement", prepare)
		return err
	})
	n := &weightedAuthorityNode{authority: a, base: fault, engine: engine, placement: placement, data: data}
	cfg := raft.Config{Directory: filepath.Join(dir, "authority", "raft"), ClusterID: "restored-group", NodeID: id, Members: f.members, ElectionTimeout: 180 * time.Millisecond, HeartbeatInterval: 25 * time.Millisecond, RPCTimeout: 100 * time.Millisecond, MaxBatchEntries: 2}
	if journal != nil {
		if err = cm.InitializeWeightedRaftFromAuthority(cfg, bytes.NewReader(journal)); err != nil {
			t.Fatal(err)
		}
	}
	cfg.Call = func(ctx context.Context, target string, req raft.Request) (raft.Response, error) {
		peer := f.peers[id+":"+target]
		peer.mu.Lock()
		defer peer.mu.Unlock()
		if peer.client == nil {
			client, err := cluster.DialRPC(ctx, f.servers[target].URL, cluster.RPCClientConfig{ClusterID: "weighted-authority", NodeID: "meta", AccessKeyID: id + "-ak", SecretAccessKey: secret + "-" + id, MaxMessageBytes: 16 << 20})
			if err != nil {
				return raft.Response{}, err
			}
			peer.client = client
		}
		var response raft.Response
		err := peer.client.Call(ctx, "authority.raft", req, &response)
		if err != nil {
			_ = peer.client.Close()
			peer.client = nil
		}
		return response, err
	}
	f.mu.Lock()
	f.nodes[id] = n
	f.mu.Unlock()
	if err = a.StartWeightedRaft(f.ctx, cfg, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestWeightedGenesisThreeHTTPReplicasNewGenerationAndLostDisk(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	weightedAuthorityPut(t, leader, "before-recovery", "preserved")
	f.putPlacement(t, leader, "old/placement")
	weightedAuthorityPut(t, leader, "second", "also-preserved")
	var original bytes.Buffer
	if err := leader.authority.ViewBarrier(context.Background(), func(cm.Status) error { return leader.authority.Export(&original) }); err != nil {
		t.Fatal(err)
	}
	oldHead := leader.authority.Status().HeadHash
	for _, member := range f.members {
		f.stop(member.ID)
	}
	restoredDir := filepath.Join(t.TempDir(), "restored-journal")
	status, err := cm.RestoreRecord(bytes.NewReader(original.Bytes()), restoredDir, cm.RestoreOptions{NodeID: "restore-a", PeerNodeID: "restore-b", Epoch: 5, Incarnation: "restored-generation", Role: cm.Leader})
	if err != nil || status.Epoch != 5 || status.Applied != 3 || status.Active {
		t.Fatal("new-generation offline journal restore", status, err)
	}
	journal, err := os.ReadFile(filepath.Join(restoredDir, "authority.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range f.members {
		if err = os.RemoveAll(filepath.Join(f.root, member.ID)); err != nil {
			t.Fatal(err)
		}
		startGenesisAuthority(t, f, member.ID, journal)
	}
	leader = f.leader("a", "b", "c")
	for _, member := range f.members {
		n := f.nodes[member.ID]
		awaitWeightedAuthority(t, func() bool { s := n.authority.Status(); return s.Applied == 3 && s.HeadHash == oldHead })
		if value(t, n.base, "before-recovery") != "preserved" || value(t, n.base, "second") != "also-preserved" || n.placement.StorageIdentity() != "weighted-shared-backend" {
			t.Fatal("new group did not reconstruct namespace plus placement")
		}
	}
	weightedAuthorityPut(t, leader, "after-recovery", "new-generation-write")
	var erased string
	for _, member := range f.members {
		if member.ID != leader.authority.Status().NodeID {
			erased = member.ID
			break
		}
	}
	f.stop(erased)
	if err = os.RemoveAll(filepath.Join(f.root, erased)); err != nil {
		t.Fatal(err)
	}
	startGenesisAuthority(t, f, erased, nil)
	rebuilt := f.nodes[erased]
	awaitWeightedAuthority(t, func() bool {
		return rebuilt.authority.Status().Applied == 4 && rebuilt.authority.RaftStatus().VotingReady
	})
	if value(t, rebuilt.base, "before-recovery") != "preserved" || value(t, rebuilt.base, "after-recovery") != "new-generation-write" {
		t.Fatal("empty disk could not replay genesis and newer commands")
	}
	oldLeaderID := leader.authority.Status().NodeID
	f.stop(oldLeaderID)
	next := f.leader("a", "b", "c")
	weightedAuthorityPut(t, next, "automatic-failover", "committed")
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err = next.authority.Check(ctx); err != nil {
		t.Fatal("new group failed automatic leadership after recovery", err)
	}
}
