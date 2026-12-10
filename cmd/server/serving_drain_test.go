package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
)

func newMetaServingDrainCLIService(t *testing.T, a *cm.Authority) (*clusterfs.Server, func() *clusterfs.Server) {
	t.Helper()
	root := t.TempDir()
	storage, err := core.New(core.Config{
		Metadata:  &meta.Options{Path: filepath.Join(root, "meta.db"), Engine: meta.EngineBolt},
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 64 << 10, Workers: 1, WriteQueue: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = storage.Close() })
	tickets, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: a.Status().ClusterID, Incarnation: "serving-drain-cli-inc",
		Nodes: map[string]cluster.NodeKeys{"meta-1": {
			TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	service, err := clusterfs.NewServer(clusterfs.ServerConfig{
		FileSystem: storage, Authority: tickets, ClusterID: a.Status().ClusterID, NodeID: a.Status().NodeID,
		Keys: map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: strings.Repeat("a", 32), Roles: []string{"admin"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, end := context.WithTimeout(context.Background(), 5*time.Second)
		defer end()
		_ = service.Close(stop)
	})
	return service, func() *clusterfs.Server { return service }
}

func TestServingDrainCLIBeginStatusAndExactEndThroughProductRoute(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	a := openFreezeTestAuthority(t)
	service, files := newMetaServingDrainCLIService(t, a)
	_ = service
	handler := newMetaMigrationAdminHandlerWithOwnerDrain(a, files, nil)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: a.Status().ClusterID, NodeID: a.Status().NodeID,
		Keys:    map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}},
		Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close(context.Background()) })
	httpServer := httptest.NewServer(rpc)
	t.Cleanup(httpServer.Close)
	root := t.TempDir()
	configPath := filepath.Join(root, "admin.json")
	encoded, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: a.Status().ClusterID, Incarnation: "admin-inc",
		MetaNodeID: a.Status().NodeID, MetaServer: httpServer.URL, AccessKeyID: "admin-ak", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}

	var output strings.Builder
	begin := &servingDrainCommand{action: "begin", config: configPath, timeout: 5 * time.Second}
	if err := begin.run(ctx, &output); err != nil {
		t.Fatalf("begin: %v", err)
	}
	var begun cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &begun); err != nil || begun.Drain == nil ||
		begun.Drain.NodeID != a.Status().NodeID || len(begun.Drain.Evidence) == 0 {
		t.Fatalf("begin output=%q result=%+v err=%v", output.String(), begun, err)
	}
	drain := *begun.Drain
	if len(begun.Drains) != 1 || begun.Drains[0].ID != drain.ID {
		t.Fatalf("begin active set=%+v", begun.Drains)
	}
	generation := metaServiceGeneration{authority: a, expected: a.Status(), servingDrain: a.ServingDrain}
	if err := generation.Gate(ctx); err == nil {
		t.Fatal("product begin did not close generation admission")
	}

	output.Reset()
	status := &servingDrainCommand{action: "status", config: configPath, timeout: 5 * time.Second}
	if err := status.run(ctx, &output); err != nil {
		t.Fatalf("status: %v", err)
	}
	var listed cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &listed); err != nil || len(listed.Drains) != 1 ||
		listed.Drains[0].ID != drain.ID || listed.Drains[0].Epoch != drain.Epoch {
		t.Fatalf("status output=%q result=%+v err=%v", output.String(), listed, err)
	}

	output.Reset()
	repeated := &servingDrainCommand{action: "begin", config: configPath, timeout: 5 * time.Second}
	repeatErr := repeated.run(ctx, &output)
	var rpcErr *cluster.RPCError
	if !errors.As(repeatErr, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("repeated begin error=%v want conflict", repeatErr)
	}
	if current, ok := a.ServingDrain(drain.NodeID); !ok || current.ID != drain.ID || current.Epoch != drain.Epoch {
		t.Fatalf("repeated begin changed the drain: %+v ok=%t", current, ok)
	}

	output.Reset()
	wrong := &servingDrainCommand{action: "end", config: configPath, nodeID: drain.NodeID, id: drain.ID, epoch: drain.Epoch + 1, timeout: 5 * time.Second}
	wrongErr := wrong.run(ctx, &output)
	if !errors.As(wrongErr, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("wrong epoch error=%v want conflict", wrongErr)
	}

	output.Reset()
	exact := &servingDrainCommand{action: "end", config: configPath, nodeID: drain.NodeID, id: drain.ID, epoch: drain.Epoch, timeout: 5 * time.Second}
	if err := exact.run(ctx, &output); err != nil {
		t.Fatalf("exact end: %v", err)
	}
	var ended cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &ended); err != nil || len(ended.Drains) != 0 {
		t.Fatalf("end output=%q result=%+v err=%v", output.String(), ended, err)
	}
	if err := generation.Gate(ctx); err != nil {
		t.Fatalf("generation after exact product End: %v", err)
	}
}

// TestServingDrainCLIFollowsReportedLeaderOnce proves the production operator
// lane can use the configured MetaServers as discovery seeds. A follower and
// leader both answer the read-only status probe; the CLI chooses the single
// highest-term leader and sends the mutation to that endpoint exactly once. A
// missing leader fails closed instead of replaying the mutation across members.
func TestServingDrainCLIFollowsReportedLeaderOnce(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leaderAuthority := openFreezeTestAuthority(t)
	service, files := newMetaServingDrainCLIService(t, leaderAuthority)
	_ = service
	keys := map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}}
	leaderRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderAuthority.Status().ClusterID, NodeID: "meta",
		Keys: keys, Handler: newMetaMigrationAdminHandlerWithOwnerDrain(leaderAuthority, files, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaderRPC.Close(context.Background()) })
	leaderHTTP := httptest.NewServer(leaderRPC)
	t.Cleanup(leaderHTTP.Close)
	followerRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderAuthority.Status().ClusterID, NodeID: "meta", Keys: keys,
		Handler: func(_ context.Context, _ cluster.Principal, method string, _ json.RawMessage) (any, error) {
			if method == cm.MethodServingDrainStatus {
				return cm.ServingDrainAdminResult{Status: cm.Status{
					Version: 1, ClusterID: leaderAuthority.Status().ClusterID, NodeID: "meta-0",
					Role: cm.Follower, LeaderID: leaderAuthority.Status().NodeID,
				}}, nil
			}
			return nil, cluster.Error(cluster.CodeNotFound, "follower only serves discovery status in this fixture")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = followerRPC.Close(context.Background()) })
	followerHTTP := httptest.NewServer(followerRPC)
	t.Cleanup(followerHTTP.Close)

	root := t.TempDir()
	configPath := filepath.Join(root, "admin.json")
	encoded, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: leaderAuthority.Status().ClusterID,
		Incarnation: "admin-inc", MetaNodeID: "meta", MetaServer: followerHTTP.URL,
		MetaServers: []string{followerHTTP.URL, leaderHTTP.URL},
		AccessKeyID: "admin-ak", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	var output strings.Builder
	begin := &servingDrainCommand{action: "begin", config: configPath, timeout: 5 * time.Second}
	if err := begin.run(ctx, &output); err != nil {
		t.Fatalf("begin through follower: %v", err)
	}
	var begun cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &begun); err != nil || begun.Drain == nil {
		t.Fatalf("begin output=%q result=%+v err=%v", output.String(), begun, err)
	}
	if begun.Drain.NodeID != leaderAuthority.Status().NodeID || len(begun.Drain.Evidence) == 0 {
		t.Fatalf("leader-followed drain=%+v", begun.Drain)
	}
	if _, ok := leaderAuthority.ServingDrain(begun.Drain.NodeID); !ok {
		t.Fatal("leader did not apply the redirected drain")
	}
	if _, ok := leaderAuthority.ServingDrain("meta-0"); ok {
		t.Fatal("follower fixture unexpectedly owns a drain record")
	}
	output.Reset()
	end := &servingDrainCommand{action: "end", config: configPath,
		nodeID: begun.Drain.NodeID, id: begun.Drain.ID, epoch: begun.Drain.Epoch, timeout: 5 * time.Second}
	if err := end.run(ctx, &output); err != nil {
		t.Fatalf("end through follower: %v", err)
	}
	if _, ok := leaderAuthority.ServingDrain(begun.Drain.NodeID); ok {
		t.Fatal("redirected end left the drain active")
	}
}

// TestServingDrainCLIExpectNodeTargetsExactMember pins the operator safety
// guard: --expect-node must address the named member. A leader is drained
// through its Files owner barrier; a healthy follower receives a pre-serving
// exclusion and must never silently retarget the leader.
func TestServingDrainCLIExpectNodeTargetsExactMember(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leaderAuthority := openFreezeTestAuthority(t)
	leaderNode := leaderAuthority.Status().NodeID
	if leaderNode == "" || leaderNode == "meta-0" {
		t.Fatalf("unexpected leader fixture member %q", leaderNode)
	}
	_, files := newMetaServingDrainCLIService(t, leaderAuthority)
	keys := map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}}
	leaderRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderAuthority.Status().ClusterID, NodeID: "meta",
		Keys: keys, Handler: newMetaMigrationAdminHandlerWithOwnerDrain(leaderAuthority, files, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaderRPC.Close(context.Background()) })
	leaderHTTP := httptest.NewServer(leaderRPC)
	t.Cleanup(leaderHTTP.Close)
	followerRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderAuthority.Status().ClusterID, NodeID: "meta", Keys: keys,
		Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method == cm.MethodServingDrainStatus {
				return cm.ServingDrainAdminResult{Status: cm.Status{
					Version: 1, ClusterID: leaderAuthority.Status().ClusterID, NodeID: "meta-0",
					Incarnation: "follower-inc", Role: cm.Follower, LeaderID: leaderNode, Term: leaderAuthority.Status().Term,
					Ready: true, VotingReady: true,
				}}, nil
			}
			if method == cm.MethodServingDrainBegin {
				var request cm.ServingDrainBeginRequest
				if err := json.Unmarshal(raw, &request); err != nil || !request.Follower {
					return nil, cluster.Error(cluster.CodeInvalidArgument, "follower target flag missing")
				}
				drain := cm.ServingDrain{
					Format: "compactfs-authority-serving-drain", Version: 2, Phase: "preserving",
					Epoch: 1, ID: "0123456789abcdef0123456789abcdef", NodeID: "meta-0",
					Started: time.Now().UTC(), Incarnation: "follower-inc", ConsensusEpoch: 1,
					Term: leaderAuthority.Status().Term, Applied: 1,
				}
				return cm.ServingDrainAdminResult{Drain: &drain, Drains: []cm.ServingDrain{drain}}, nil
			}
			return nil, cluster.Error(cluster.CodeNotFound, "follower only serves discovery status in this fixture")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = followerRPC.Close(context.Background()) })
	followerHTTP := httptest.NewServer(followerRPC)
	t.Cleanup(followerHTTP.Close)

	root := t.TempDir()
	configPath := filepath.Join(root, "admin.json")
	encoded, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: leaderAuthority.Status().ClusterID,
		Incarnation: "admin-inc", MetaNodeID: "meta", MetaServer: followerHTTP.URL,
		MetaServers: []string{followerHTTP.URL, leaderHTTP.URL},
		AccessKeyID: "admin-ak", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}

	// Asking for the follower records only that follower; the leader remains
	// untouched because the CLI sends the follower-target flag to the named
	// endpoint rather than silently forwarding a leader drain.
	var output strings.Builder
	followerTarget := &servingDrainCommand{action: "begin", config: configPath, expectNode: "meta-0", timeout: 5 * time.Second}
	if err := followerTarget.run(ctx, &output); err != nil {
		t.Fatalf("follower --expect-node begin: %v", err)
	}
	var followerResult cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &followerResult); err != nil || followerResult.Drain == nil {
		t.Fatalf("follower begin output=%q result=%+v err=%v", output.String(), followerResult, err)
	}
	if followerResult.Drain.NodeID != "meta-0" || followerResult.Drain.Phase != "preserving" {
		t.Fatalf("follower drain=%+v", followerResult.Drain)
	}
	if _, ok := leaderAuthority.ServingDrain(leaderNode); ok {
		t.Fatal("follower target silently retired the leader serving generation")
	}

	// An explicit follower --server with a leader --expect-node is a contradiction.
	explicit := &servingDrainCommand{action: "begin", config: configPath, server: followerHTTP.URL + "/v1/control", expectNode: leaderNode, timeout: 5 * time.Second}
	err = explicit.run(ctx, &output)
	if err == nil || !strings.Contains(err.Error(), "--expect-node") {
		t.Fatalf("explicit follower server error=%v", err)
	}

	// Naming the real leader succeeds exactly once and records that member.
	exact := &servingDrainCommand{action: "begin", config: configPath, expectNode: leaderNode, timeout: 5 * time.Second}
	output.Reset()
	if err := exact.run(ctx, &output); err != nil {
		t.Fatalf("leader --expect-node begin: %v", err)
	}
	var begun cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &begun); err != nil || begun.Drain == nil {
		t.Fatalf("begin output=%q result=%+v err=%v", output.String(), begun, err)
	}
	if begun.Drain.NodeID != leaderNode {
		t.Fatalf("drained member %q, want %q", begun.Drain.NodeID, leaderNode)
	}
	output.Reset()
	end := &servingDrainCommand{action: "end", config: configPath,
		nodeID: begun.Drain.NodeID, id: begun.Drain.ID, epoch: begun.Drain.Epoch, timeout: 5 * time.Second}
	if err := end.run(ctx, &output); err != nil {
		t.Fatalf("end: %v", err)
	}
}

func TestServingDrainCLIParsesStrictIdentity(t *testing.T) {
	base := []string{"--config=", "--cluster-config", filepath.Join(t.TempDir(), "admin.json"), "--server", "http://127.0.0.1:1"}
	withBase := func(extra ...string) []string {
		return append(append([]string{}, base...), extra...)
	}
	for name, args := range map[string][]string{
		"missing action":           {},
		"unknown action":           {"clear"},
		"end without node":         append([]string{"end"}, withBase("--id", "0123456789abcdef0123456789abcdef", "--epoch", "1")...),
		"end without id":           append([]string{"end"}, withBase("--node-id", "meta-1", "--epoch", "1")...),
		"end without epoch":        append([]string{"end"}, withBase("--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef")...),
		"end with zero epoch":      append([]string{"end"}, withBase("--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef", "--epoch", "0")...),
		"expect-node on end":       append([]string{"end"}, withBase("--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef", "--epoch", "1", "--expect-node", "meta-1")...),
		"begin expect-node spaces": append([]string{"begin"}, withBase("--expect-node", " meta-1")...),
		"positional":               append([]string{"status"}, withBase("extra")...),
	} {
		t.Run(name, func(t *testing.T) {
			var command Command
			if err := command.Init(append([]string{"drain"}, args...)...); err == nil {
				t.Fatalf("args %q were accepted", args)
			}
		})
	}
	var command Command
	if err := command.Init(append([]string{"drain", "end"}, withBase(
		"--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef", "--epoch", "7")...)...); err != nil {
		t.Fatal(err)
	}
	if command.servingDrain == nil || command.servingDrain.action != "end" || command.servingDrain.epoch != 7 ||
		command.servingDrain.nodeID != "meta-1" {
		t.Fatalf("unexpected serving drain command: %+v", command.servingDrain)
	}
	for name, extra := range map[string][]string{
		"begin id only":    {"--migration-id", strings.Repeat("1", 32)},
		"begin token only": {"--token", strings.Repeat("a", 64)},
	} {
		t.Run(name, func(t *testing.T) {
			var command Command
			if err := command.Init(append([]string{"drain", "begin"}, withBase(extra...)...)...); err == nil {
				t.Fatalf("args %q were accepted", extra)
			}
		})
	}
	for name, extra := range map[string][]string{
		"end id only":    {"--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef", "--epoch", "7", "--migration-id", strings.Repeat("1", 32)},
		"end token only": {"--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef", "--epoch", "7", "--token", strings.Repeat("a", 64)},
	} {
		t.Run(name, func(t *testing.T) {
			var command Command
			if err := command.Init(append([]string{"drain", "end"}, withBase(extra...)...)...); err == nil {
				t.Fatalf("args %q were accepted", extra)
			}
		})
	}
	var hold Command
	if err := hold.Init(append([]string{"drain", "begin"}, withBase(
		"--migration-id", strings.Repeat("1", 32), "--token", strings.Repeat("a", 64))...)...); err != nil {
		t.Fatal(err)
	}
	if hold.servingDrain == nil || hold.servingDrain.migrationID != strings.Repeat("1", 32) ||
		hold.servingDrain.token != strings.Repeat("a", 64) {
		t.Fatalf("unexpected begin-under-migration command: %+v", hold.servingDrain)
	}
	var holdEnd Command
	if err := holdEnd.Init(append([]string{"drain", "end"}, withBase(
		"--node-id", "meta-1", "--id", "0123456789abcdef0123456789abcdef", "--epoch", "7",
		"--migration-id", strings.Repeat("1", 32), "--token", strings.Repeat("a", 64))...)...); err != nil {
		t.Fatal(err)
	}
	if holdEnd.servingDrain == nil || holdEnd.servingDrain.migrationID != strings.Repeat("1", 32) ||
		holdEnd.servingDrain.token != strings.Repeat("a", 64) || holdEnd.servingDrain.epoch != 7 {
		t.Fatalf("unexpected end-under-migration command: %+v", holdEnd.servingDrain)
	}
}

// TestServingDrainCLIBeginUnderMigrationHoldThroughProductRoute exercises the
// supervisor path: the member's serving generation was retired by an
// operator-held migration fence, and the restarted process records its drain
// against that exact applied hold without reopening the ordinary active lane.
func TestServingDrainCLIBeginUnderMigrationHoldThroughProductRoute(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	root := t.TempDir()
	cfg := cm.Config{
		Directory: filepath.Join(root, "authority"), ClusterID: "serving-drain-hold-cluster",
		NodeID: "meta-1", PeerNodeID: "raft:meta-1", Incarnation: "inc-1", Epoch: 1,
		Role: cm.Leader, Weighted: true, ReplicationTimeout: 2 * time.Second,
	}
	a, err := cm.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	raftConfig := raft.Config{
		Directory: filepath.Join(root, "raft"), ClusterID: cfg.ClusterID, NodeID: cfg.NodeID,
		Members:         []raft.Member{{ID: cfg.NodeID, Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(ctx, raftConfig, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("authority did not activate: %+v", a.Status())
	}
	template := cm.NewMigrationFenceTemplate(strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32),
		cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1})
	token := strings.Repeat("a", 64)
	evidence := json.RawMessage(`{"namespaces":[{"mutation_ops":0,"namespace_id":"root"}],"node_id":"meta-1","version":1}`)
	operation, err := a.FenceAndBeginMigrationOperationWithEvidence(ctx, template, token, evidence)
	if err != nil {
		t.Fatalf("fence and begin with evidence: %v", err)
	}
	fenced := a.Status()
	if fenced.Active || fenced.Role != cm.Leader || fenced.Activation == 0 {
		t.Fatalf("fixture is not a retired stable leader: %+v", fenced)
	}

	handler := newMetaMigrationAdminHandlerWithOwnerDrain(a, nil, nil)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: a.Status().ClusterID, NodeID: a.Status().NodeID,
		Keys:    map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}},
		Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close(context.Background()) })
	httpServer := httptest.NewServer(rpc)
	t.Cleanup(httpServer.Close)
	configPath := filepath.Join(root, "admin.json")
	encoded, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: a.Status().ClusterID, Incarnation: "admin-inc",
		MetaNodeID: a.Status().NodeID, MetaServer: httpServer.URL, AccessKeyID: "admin-ak", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}

	// The ordinary begin lane must stay closed on this fenced member.
	var output strings.Builder
	ordinary := &servingDrainCommand{action: "begin", config: configPath, timeout: 5 * time.Second}
	var rpcErr *cluster.RPCError
	if err := ordinary.run(ctx, &output); err == nil {
		t.Fatal("ordinary drain begin on a fenced member was accepted")
	} else if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("ordinary begin on fenced member error=%v want unavailable", err)
	}

	output.Reset()
	begin := &servingDrainCommand{
		action: "begin", config: configPath, timeout: 5 * time.Second,
		migrationID: operation.MigrationID, token: token, expectNode: fenced.NodeID,
	}
	if err := begin.run(ctx, &output); err != nil {
		t.Fatalf("begin under applied hold: %v", err)
	}
	var begun cm.ServingDrainAdminResult
	if err := json.Unmarshal([]byte(output.String()), &begun); err != nil {
		t.Fatal(err)
	}
	canonicalEvidence, err := canonicalJSONObject(evidence)
	if err != nil {
		t.Fatal(err)
	}
	if begun.Drain != nil {
		var normalized json.RawMessage
		normalized, err = canonicalJSONObject(begun.Drain.Evidence)
		if err != nil {
			t.Fatalf("normalize returned evidence: %v", err)
		}
		if string(normalized) != string(canonicalEvidence) {
			t.Fatalf("begin under hold returned evidence %s want %s", normalized, canonicalEvidence)
		}
	}
	if begun.Drain == nil || begun.Drain.NodeID != fenced.NodeID || begun.Drain.ID == "" || begun.Drain.Epoch == 0 ||
		begun.Drain.Activation != fenced.Activation || begun.Drain.Applied != fenced.Applied {
		t.Fatalf("begin under hold output=%q result=%+v fenced=%+v", output.String(), begun, fenced)
	}
	drain := *begun.Drain
	if after := a.Status(); after.Active || after.Last != fenced.Last || after.Applied != fenced.Applied {
		t.Fatalf("begin under hold reactivated serving or moved the cut: %+v", after)
	}

	output.Reset()
	wrong := &servingDrainCommand{
		action: "begin", config: configPath, timeout: 5 * time.Second,
		migrationID: operation.MigrationID, token: strings.Repeat("b", 64),
	}
	if err := wrong.run(ctx, &output); err == nil {
		t.Fatal("wrong hold token was accepted")
	} else if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("wrong hold token error=%v want conflict", err)
	}

	output.Reset()
	exact := &servingDrainCommand{
		action: "end", config: configPath, timeout: 5 * time.Second,
		nodeID: drain.NodeID, id: drain.ID, epoch: drain.Epoch,
		migrationID: operation.MigrationID, token: token,
	}
	if err := exact.run(ctx, &output); err != nil {
		t.Fatalf("exact end under hold: %v", err)
	}
	if _, ok := a.ServingDrain(drain.NodeID); ok {
		t.Fatal("exact end under hold left the drain active")
	}
}

func TestServingDrainCLIRequiresAdminBeforeDial(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, "client.json")
	encoded, _ := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "client", ClusterID: "c", Incarnation: "i",
		MetaNodeID: "meta-1", MetaServer: "http://127.0.0.1:1", AccessKeyID: "ak", SecretAccessKey: strings.Repeat("s", 32),
	})
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	command := &servingDrainCommand{action: "status", config: configPath, timeout: time.Second}
	var output strings.Builder
	if err := command.run(t.Context(), &output); err == nil || !strings.Contains(err.Error(), "requires admin credentials") {
		t.Fatalf("non-admin config error=%v", err)
	}
}
