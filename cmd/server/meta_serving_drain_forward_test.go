package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestServingDrainFollowerForwardsExactLeaderMutation exercises the real RPC
// path where an operator sends a drain mutation to a follower. The follower
// must forward the exact request once to the leader named by its applied
// Authority view; the leader samples its own Files owner barrier, applies the
// drain, and accepts the exact end through the same follower.
func TestServingDrainFollowerForwardsExactLeaderMutation(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leader := openFreezeTestAuthority(t)
	_, files := newMetaServingDrainCLIService(t, leader)
	keys := map[string]cluster.Identity{
		"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
		"meta-ak":  {Principal: "meta-0", SecretAccessKey: secret, Roles: []string{"meta"}},
	}
	leaderRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leader.Status().ClusterID, NodeID: leader.Status().NodeID, Keys: keys,
		Handler: newMetaMigrationAdminHandlerWithOwnerDrain(leader, files, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaderRPC.Close(context.Background()) })
	leaderHTTP := httptest.NewServer(leaderRPC)
	t.Cleanup(leaderHTTP.Close)

	followerStatus := cm.Status{
		Version: 1, ClusterID: leader.Status().ClusterID, NodeID: "meta-0",
		Role: cm.Follower, LeaderID: leader.Status().NodeID, Term: leader.Status().Term,
	}
	followerRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leader.Status().ClusterID, NodeID: "meta-0", Keys: keys,
		Handler: newMetaServingDrainForwarder(cluster.Config{
			Version: cluster.ProtocolVersion, Role: "meta", ClusterID: leader.Status().ClusterID,
			Incarnation: "follower-inc", MetaNodeID: "meta-0", MetaServer: "http://127.0.0.1:1",
			ReplicaAccessKeyID: "meta-ak", ReplicaSecretAccessKey: secret,
			Consensus: &cluster.ConsensusConfig{Version: 1, GroupID: "drain-forward", Generation: 1, Members: []cluster.ConsensusMember{
				{ID: "meta-0", Endpoint: "http://127.0.0.1:1", Weight: 1, Priority: 100},
				{ID: leader.Status().NodeID, Endpoint: leaderHTTP.URL, Weight: 1, Priority: 100},
			}},
		}, func() cm.Status { return followerStatus }, func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
			return nil, cluster.Error(cluster.CodeNotFound, "follower does not serve drain mutations locally")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = followerRPC.Close(context.Background()) })
	followerHTTP := httptest.NewServer(followerRPC)
	t.Cleanup(followerHTTP.Close)

	adminCfg := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: leader.Status().ClusterID,
		Incarnation: "admin-inc", MetaNodeID: "meta-0", MetaServer: followerHTTP.URL,
		AccessKeyID: "admin-ak", SecretAccessKey: secret,
	}
	var begun cm.ServingDrainAdminResult
	if err := servingDrainCall(ctx, adminCfg, followerHTTP.URL+"/v1/control", cm.MethodServingDrainBegin, struct{}{}, &begun); err != nil {
		t.Fatalf("begin through follower: %v", err)
	}
	if begun.Drain == nil || begun.Drain.NodeID != leader.Status().NodeID || len(begun.Drain.Evidence) == 0 {
		t.Fatalf("leader-followed drain=%+v", begun.Drain)
	}
	if _, ok := leader.ServingDrain(begun.Drain.NodeID); !ok {
		t.Fatal("leader did not apply the forwarded drain")
	}
	if _, ok := leader.ServingDrain("meta-0"); ok {
		t.Fatal("follower identity unexpectedly owns a drain record")
	}
	var ended cm.ServingDrainAdminResult
	request := cm.ServingDrainEndRequest{NodeID: begun.Drain.NodeID, ID: begun.Drain.ID, Epoch: begun.Drain.Epoch}
	if err := servingDrainCall(ctx, adminCfg, followerHTTP.URL+"/v1/control", cm.MethodServingDrainEnd, request, &ended); err != nil {
		t.Fatalf("end through follower: %v", err)
	}
	if _, ok := leader.ServingDrain(begun.Drain.NodeID); ok {
		t.Fatal("forwarded end left the drain active")
	}
}

// TestServingDrainForwardRejectsStaleTermAndForeignRole proves the exact-term
// guard on the receiving leader and that the internal forward method is not an
// admin bypass: the request has to come from a Meta service identity.
func TestServingDrainForwardRejectsStaleTermAndForeignRole(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leader := openFreezeTestAuthority(t)
	keys := map[string]cluster.Identity{
		"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
		"meta-ak":  {Principal: "meta-0", SecretAccessKey: secret, Roles: []string{"meta"}},
	}
	handler := newMetaMigrationAdminHandlerWithOwnerDrain(leader, nil, nil)
	leaderRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leader.Status().ClusterID, NodeID: leader.Status().NodeID, Keys: keys, Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaderRPC.Close(context.Background()) })
	leaderHTTP := httptest.NewServer(leaderRPC)
	t.Cleanup(leaderHTTP.Close)

	stale := cm.Status{
		Version: 1, ClusterID: leader.Status().ClusterID, NodeID: "meta-0",
		Role: cm.Follower, LeaderID: leader.Status().NodeID, Term: leader.Status().Term + 1,
	}
	var staleErr error
	var staleResult cm.ServingDrainAdminResult
	followerRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leader.Status().ClusterID, NodeID: "meta-0", Keys: keys,
		Handler: newMetaServingDrainForwarder(cluster.Config{
			Version: cluster.ProtocolVersion, Role: "meta", ClusterID: leader.Status().ClusterID,
			Incarnation: "follower-inc", MetaNodeID: "meta-0", MetaServer: "http://127.0.0.1:1",
			ReplicaAccessKeyID: "meta-ak", ReplicaSecretAccessKey: secret,
			Consensus: &cluster.ConsensusConfig{Version: 1, GroupID: "drain-forward", Generation: 1, Members: []cluster.ConsensusMember{
				{ID: "meta-0", Endpoint: "http://127.0.0.1:1", Weight: 1, Priority: 100},
				{ID: leader.Status().NodeID, Endpoint: leaderHTTP.URL, Weight: 1, Priority: 100},
			}},
		}, func() cm.Status { return stale }, func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
			return nil, cluster.Error(cluster.CodeNotFound, "follower does not serve drain mutations locally")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = followerRPC.Close(context.Background()) })
	followerHTTP := httptest.NewServer(followerRPC)
	t.Cleanup(followerHTTP.Close)
	adminCfg := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: leader.Status().ClusterID,
		Incarnation: "admin-inc", MetaNodeID: "meta-0", MetaServer: followerHTTP.URL,
		AccessKeyID: "admin-ak", SecretAccessKey: secret,
	}
	staleErr = servingDrainCall(ctx, adminCfg, followerHTTP.URL+"/v1/control", cm.MethodServingDrainBegin, struct{}{}, &staleResult)
	if staleErr == nil || !strings.Contains(staleErr.Error(), "exact leader term") {
		t.Fatalf("stale-term forward err=%v, want exact leader rejection", staleErr)
	}
	if len(leader.Status().NodeID) == 0 {
		t.Fatal("leader identity disappeared")
	}

	adminRPC, err := cluster.DialRPC(ctx, leaderHTTP.URL+"/v1/control", cluster.RPCClientConfig{
		ClusterID: leader.Status().ClusterID, NodeID: leader.Status().NodeID,
		AccessKeyID: "admin-ak", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer adminRPC.Close()
	forward := servingDrainForwardRequest{
		Method: cm.MethodServingDrainBegin, Payload: json.RawMessage(`{}`),
		CallerID: "operator", LeaderID: leader.Status().NodeID, Term: leader.Status().Term,
	}
	var forbidden cm.ServingDrainAdminResult
	if err := adminRPC.Call(ctx, methodServingDrainForward, forward, &forbidden); err == nil || !strings.Contains(err.Error(), "meta service role") {
		t.Fatalf("admin forward err=%v, want meta-role denial", err)
	}
}
