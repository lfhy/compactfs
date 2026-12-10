package server

import (
	"context"
	"encoding/json"
	"errors"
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

// TestServingDrainFollowerPreServingExclusion exercises the new target-member
// forwarding path. The follower remains a follower, so it has no Files owner
// barrier to sample; its exact applied status is sent to the leader, which is
// responsible for proposing the per-member pre-serving exclusion.
func TestServingDrainFollowerPreServingExclusion(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leader := openFreezeTestAuthority(t)
	leaderStatus := leader.Status()
	keys := map[string]cluster.Identity{
		"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
		"meta-ak":  {Principal: "meta-0", SecretAccessKey: secret, Roles: []string{"meta"}},
	}
	followerStatus := cm.Status{
		Version: 1, ClusterID: leaderStatus.ClusterID, NodeID: "follower",
		Incarnation: "follower-inc", Epoch: leaderStatus.Epoch, Role: cm.Follower,
		Last: leaderStatus.Applied, Committed: leaderStatus.Applied, Applied: leaderStatus.Applied,
		HeadHash: leaderStatus.HeadHash, Ready: true, VotingReady: true, Term: leaderStatus.Term, LeaderID: leaderStatus.NodeID,
	}
	var forwarded cm.ServingDrainBeginMemberRequest
	fakeBeginMember := func(_ context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method != cm.MethodServingDrainBeginMember || !principalHasRole(principal, "admin") {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "unexpected leader method")
		}
		if err := json.Unmarshal(raw, &forwarded); err != nil {
			return nil, err
		}
		drain := cm.ServingDrain{
			Format: "compactfs-authority-serving-drain", Version: 2, Phase: "preserving",
			Epoch: 1, ID: "0123456789abcdef0123456789abcdef", NodeID: forwarded.Target.NodeID,
			Started: time.Now().UTC(), Incarnation: forwarded.Target.Incarnation,
			ConsensusEpoch: forwarded.Target.Epoch, Term: forwarded.Target.Term,
			Applied: forwarded.Target.Applied, HeadHash: forwarded.Target.HeadHash,
		}
		return cm.ServingDrainAdminResult{Status: leaderStatus, Drain: &drain, Drains: []cm.ServingDrain{drain}}, nil
	}
	leaderRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderStatus.ClusterID, NodeID: leaderStatus.NodeID, Keys: keys,
		Handler: func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
			return handleServingDrainForward(ctx, principal, raw, leader, fakeBeginMember)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaderRPC.Close(context.Background()) })
	leaderHTTP := httptest.NewServer(leaderRPC)
	t.Cleanup(leaderHTTP.Close)

	followerRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderStatus.ClusterID, NodeID: "meta-0", Keys: keys,
		Handler: newMetaServingDrainForwarder(cluster.Config{
			Version: cluster.ProtocolVersion, Role: "meta", ClusterID: leaderStatus.ClusterID,
			Incarnation: "follower-inc", MetaNodeID: "meta-0", MetaServer: "http://127.0.0.1:1",
			ReplicaAccessKeyID: "meta-ak", ReplicaSecretAccessKey: secret,
			Consensus: &cluster.ConsensusConfig{Version: 1, GroupID: "drain-forward", Generation: 1, Members: []cluster.ConsensusMember{
				{ID: "meta-0", Endpoint: "http://127.0.0.1:1", Weight: 1, Priority: 100},
				{ID: leaderStatus.NodeID, Endpoint: leaderHTTP.URL, Weight: 1, Priority: 100},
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
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: leaderStatus.ClusterID,
		Incarnation: "admin-inc", MetaNodeID: "meta-0", MetaServer: followerHTTP.URL,
		AccessKeyID: "admin-ak", SecretAccessKey: secret,
	}
	var result cm.ServingDrainAdminResult
	if err := servingDrainCall(ctx, adminCfg, followerHTTP.URL+"/v1/control", cm.MethodServingDrainBegin,
		cm.ServingDrainBeginRequest{Follower: true}, &result); err != nil {
		t.Fatalf("begin follower pre-serving exclusion: %v", err)
	}
	if result.Drain == nil || result.Drain.NodeID != followerStatus.NodeID || result.Drain.Phase != "preserving" {
		t.Fatalf("follower pre-serving result=%+v", result)
	}
	if forwarded.Target.NodeID != followerStatus.NodeID || forwarded.Target.Incarnation != followerStatus.Incarnation ||
		forwarded.Target.Term != followerStatus.Term || forwarded.Target.LeaderID != leaderStatus.NodeID {
		t.Fatalf("leader received target=%+v want=%+v", forwarded.Target, followerStatus)
	}
}

// TestServingDrainFollowerPreServingExclusionUnderMigration verifies the
// authenticated two-hop path for a hold-aware follower exclusion. The target
// follower must prove the exact migration hold in its own applied state before
// its status is attached; the leader revalidates that status and resolves the
// hold independently before proposing.
func TestServingDrainFollowerPreServingExclusionUnderMigration(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leader := openFreezeTestAuthority(t)
	leaderStatus := leader.Status()
	keys := map[string]cluster.Identity{
		"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
		"meta-ak":  {Principal: "meta-0", SecretAccessKey: secret, Roles: []string{"meta"}},
	}
	migrationID := strings.Repeat("1", 32)
	token := strings.Repeat("a", 64)
	followerStatus := cm.Status{
		Version: 1, ClusterID: leaderStatus.ClusterID, NodeID: "meta-0",
		Incarnation: "follower-inc", Epoch: leaderStatus.Epoch, Role: cm.Follower,
		Last: leaderStatus.Applied, Committed: leaderStatus.Applied, Applied: leaderStatus.Applied,
		HeadHash: leaderStatus.HeadHash, Ready: true, VotingReady: true,
		Term: leaderStatus.Term, LeaderID: leaderStatus.NodeID,
	}
	var forwarded cm.ServingDrainBeginMemberUnderMigrationRequest
	var verifiedID, verifiedToken string
	fakeBeginMember := func(_ context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method != cm.MethodServingDrainBeginMemberUnderMigration || !principalHasRole(principal, "admin") {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "unexpected leader method")
		}
		if err := json.Unmarshal(raw, &forwarded); err != nil {
			return nil, err
		}
		drain := cm.ServingDrain{
			Format: "compactfs-authority-serving-drain", Version: 2, Phase: "preserving",
			Epoch: 1, ID: "0123456789abcdef0123456789abcdef", NodeID: forwarded.Target.NodeID,
			Started: time.Now().UTC(), Incarnation: forwarded.Target.Incarnation,
			ConsensusEpoch: forwarded.Target.Epoch, Term: forwarded.Target.Term,
			Applied: forwarded.Target.Applied, HeadHash: forwarded.Target.HeadHash,
		}
		return cm.ServingDrainAdminResult{Status: leaderStatus, Drain: &drain, Drains: []cm.ServingDrain{drain}}, nil
	}
	leaderRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderStatus.ClusterID, NodeID: leaderStatus.NodeID, Keys: keys,
		Handler: func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
			return handleServingDrainForward(ctx, principal, raw, leader, fakeBeginMember)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaderRPC.Close(context.Background()) })
	leaderHTTP := httptest.NewServer(leaderRPC)
	t.Cleanup(leaderHTTP.Close)

	followerRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderStatus.ClusterID, NodeID: "meta-0", Keys: keys,
		Handler: newMetaServingDrainForwarder(cluster.Config{
			Version: cluster.ProtocolVersion, Role: "meta", ClusterID: leaderStatus.ClusterID,
			Incarnation: "follower-inc", MetaNodeID: "meta-0", MetaServer: "http://127.0.0.1:1",
			ReplicaAccessKeyID: "meta-ak", ReplicaSecretAccessKey: secret,
			Consensus: &cluster.ConsensusConfig{Version: 1, GroupID: "drain-forward", Generation: 1, Members: []cluster.ConsensusMember{
				{ID: "meta-0", Endpoint: "http://127.0.0.1:1", Weight: 1, Priority: 100},
				{ID: leaderStatus.NodeID, Endpoint: leaderHTTP.URL, Weight: 1, Priority: 100},
			}},
		}, func() cm.Status { return followerStatus }, func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
			return nil, cluster.Error(cluster.CodeNotFound, "follower does not serve drain mutations locally")
		}, func(gotMigrationID, gotToken string) error {
			verifiedID, verifiedToken = gotMigrationID, gotToken
			if gotMigrationID != migrationID || gotToken != token {
				return cm.ErrMigrationOperationNotFound
			}
			return nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = followerRPC.Close(context.Background()) })
	followerHTTP := httptest.NewServer(followerRPC)
	t.Cleanup(followerHTTP.Close)

	adminCfg := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: leaderStatus.ClusterID,
		Incarnation: "admin-inc", MetaNodeID: "meta-0", MetaServer: followerHTTP.URL,
		AccessKeyID: "admin-ak", SecretAccessKey: secret,
	}
	var result cm.ServingDrainAdminResult
	request := cm.ServingDrainBeginUnderMigrationRequest{MigrationID: migrationID, Token: token, Follower: true}
	if err := servingDrainCall(ctx, adminCfg, followerHTTP.URL+"/v1/control", cm.MethodServingDrainBeginUnderMigration, request, &result); err != nil {
		t.Fatalf("begin follower pre-serving exclusion under migration: %v", err)
	}
	if verifiedID != migrationID || verifiedToken != token {
		t.Fatalf("follower verified hold id/token=%q/%q want=%q/%q", verifiedID, verifiedToken, migrationID, token)
	}
	if result.Drain == nil || result.Drain.NodeID != followerStatus.NodeID || result.Drain.Phase != "preserving" {
		t.Fatalf("follower under-migration result=%+v", result)
	}
	if forwarded.MigrationID != migrationID || forwarded.Token != token || forwarded.Target.NodeID != followerStatus.NodeID ||
		forwarded.Target.Incarnation != followerStatus.Incarnation || forwarded.Target.Term != followerStatus.Term ||
		forwarded.Target.LeaderID != leaderStatus.NodeID {
		t.Fatalf("leader received under-migration request=%+v want target=%+v", forwarded, followerStatus)
	}

	var denied cm.ServingDrainAdminResult
	wrong := request
	wrong.Token = strings.Repeat("b", 64)
	err = servingDrainCall(ctx, adminCfg, followerHTTP.URL+"/v1/control", cm.MethodServingDrainBeginUnderMigration, wrong, &denied)
	var rpcErr *cluster.RPCError
	if err == nil || !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("wrong follower hold error=%v want conflict", err)
	}
	if denied.Drain != nil {
		t.Fatalf("wrong hold fabricated a drain: %+v", denied)
	}
}

// TestServingDrainForwardRoutesEndUnderMigration proves the internal forward
// path recognizes the hold-aware End without treating it as a target-bearing
// begin or rewriting its exact payload. The Authority operation itself is
// exercised by the real hold lifecycle; this test isolates the router boundary.
func TestServingDrainForwardRoutesEndUnderMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	leader := openFreezeTestAuthority(t)
	status := leader.Status()
	if status.Role != cm.Leader || status.NodeID == "" || status.Term == 0 {
		t.Fatalf("leader fixture is not stable: %+v", status)
	}
	want := cm.ServingDrainEndUnderMigrationRequest{
		MigrationID: strings.Repeat("1", 32), Token: strings.Repeat("a", 64),
		NodeID: "meta-2", ID: "0123456789abcdef0123456789abcdef", Epoch: 7,
	}
	payload, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(servingDrainForwardRequest{
		Method: cm.MethodServingDrainEndUnderMigration, Payload: payload,
		CallerID: "operator", LeaderID: status.NodeID, Term: status.Term,
	})
	if err != nil {
		t.Fatal(err)
	}
	called := false
	result, err := handleServingDrainForward(ctx,
		cluster.Principal{ID: "meta-0", Roles: []string{"meta"}}, raw, leader,
		func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
			called = true
			if method != cm.MethodServingDrainEndUnderMigration || principal.ID != "forwarded:operator" || !principalHasRole(principal, "admin") {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "unexpected forwarded End")
			}
			var got cm.ServingDrainEndUnderMigrationRequest
			if err := json.Unmarshal(raw, &got); err != nil {
				return nil, err
			}
			if got != want {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "hold-aware End payload changed")
			}
			return cm.ServingDrainAdminResult{Status: status}, nil
		})
	if err != nil {
		t.Fatalf("route hold-aware End: %v", err)
	}
	if !called {
		t.Fatal("hold-aware End was not dispatched")
	}
	if got, ok := result.(cm.ServingDrainAdminResult); !ok || got.Status.NodeID != status.NodeID {
		t.Fatalf("hold-aware End result=%T %+v", result, result)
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
