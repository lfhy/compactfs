package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestServingDrainCLIPreflightGoAndRefusals pins the read-only operator gate:
// one real weighted leader Authority plus a follower status endpoint. A clean
// cluster returns go; an engine mismatch, an undeclared drain and an
// unreachable endpoint each return no-go while still printing the decision.
func TestServingDrainCLIPreflightGoAndRefusals(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leaderAuthority := openFreezeTestAuthority(t)
	leaderStatus := leaderAuthority.Status()
	if leaderStatus.Consensus == "" || leaderStatus.Role != cm.Leader {
		t.Fatalf("unexpected leader fixture status: %+v", leaderStatus)
	}
	_, files := newMetaServingDrainCLIService(t, leaderAuthority)
	keys := map[string]cluster.Identity{"admin-ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}}
	leaderHandler := newMetaMigrationAdminHandlerWithOwnerDrain(leaderAuthority, files, nil)
	var quorumReads atomic.Int64
	var quorumDown atomic.Bool
	leaderRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderStatus.ClusterID, NodeID: "meta",
		Keys: keys, Handler: func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method == cm.MethodServingDrainStatusQuorum {
				quorumReads.Add(1)
				if quorumDown.Load() {
					return nil, cluster.Error(cluster.CodeUnavailable, "quorum status is unavailable")
				}
			}
			return leaderHandler(ctx, principal, method, raw)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaderRPC.Close(context.Background()) })
	leaderHTTP := httptest.NewServer(leaderRPC)
	t.Cleanup(leaderHTTP.Close)

	follower := cm.Status{
		Version: 1, ClusterID: leaderStatus.ClusterID, NodeID: "meta-0",
		Role: cm.Follower, LeaderID: leaderStatus.NodeID, Term: leaderStatus.Term,
		Consensus: leaderStatus.Consensus, Last: leaderStatus.Last, Committed: leaderStatus.Committed,
		Applied: leaderStatus.Applied, HeadHash: leaderStatus.HeadHash, Ready: true,
	}
	var drain *cm.ServingDrain
	var followerDown bool
	followerRPC, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderStatus.ClusterID, NodeID: "meta", Keys: keys,
		Handler: func(_ context.Context, _ cluster.Principal, method string, _ json.RawMessage) (any, error) {
			if method != cm.MethodServingDrainStatus {
				return nil, cluster.Error(cluster.CodeNotFound, "follower only serves preflight status")
			}
			if followerDown {
				return nil, cluster.Error(cluster.CodeUnavailable, "follower is down for the negative case")
			}
			result := cm.ServingDrainAdminResult{Status: follower}
			if drain != nil {
				result.Drains = []cm.ServingDrain{*drain}
			}
			return result, nil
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
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: leaderStatus.ClusterID,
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

	members := "meta-0," + leaderStatus.NodeID
	run := func(expectEngine, allow string) (string, error) {
		var output strings.Builder
		command := &servingDrainCommand{action: "preflight", config: configPath,
			expectMembers: members, allowDrained: allow, expectEngine: expectEngine, timeout: 5 * time.Second}
		err := command.run(ctx, &output)
		return output.String(), err
	}

	encodedResult, err := run(leaderStatus.Consensus, "")
	if err != nil {
		t.Fatalf("clean preflight: %v", err)
	}
	var goResult servingDrainPreflightResult
	if err := json.Unmarshal([]byte(encodedResult), &goResult); err != nil {
		t.Fatal(err)
	}
	if goResult.Decision != "go" || goResult.Format != servingDrainPreflightFormat {
		t.Fatalf("clean preflight result=%+v", goResult)
	}
	if quorumReads.Load() == 0 {
		t.Fatal("clean preflight did not perform a quorum-backed leader read")
	}
	cfg, err := cluster.LoadConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	endpoints := []string{followerHTTP.URL, leaderHTTP.URL}
	pinned := evaluateServingDrainPreflight(ctx, cfg, endpoints, servingDrainPreflightOptions{
		ExpectedClusterID: leaderStatus.ClusterID,
		ExpectedEngine:    leaderStatus.Consensus,
	})
	if pinned.Decision != "go" {
		t.Fatalf("expected-cluster source preflight = %+v", pinned)
	}
	wrongCluster := evaluateServingDrainPreflight(ctx, cfg, endpoints, servingDrainPreflightOptions{
		ExpectedClusterID: "other-cluster",
		ExpectedEngine:    leaderStatus.Consensus,
	})
	if wrongCluster.Decision != "no-go" {
		t.Fatalf("wrong-cluster source preflight = %+v", wrongCluster)
	}
	wrongClusterCheck := false
	for _, current := range wrongCluster.Checks {
		if current.Name == "expected_cluster" && !current.OK {
			wrongClusterCheck = true
		}
	}
	if !wrongClusterCheck {
		t.Fatalf("wrong-cluster preflight lacks failing expected_cluster check: %+v", wrongCluster.Checks)
	}

	encodedResult, err = run("hashicorp-raft", "")
	if err == nil {
		t.Fatal("engine mismatch was accepted")
	}
	var noGo servingDrainPreflightResult
	if err := json.Unmarshal([]byte(encodedResult), &noGo); err != nil {
		t.Fatal(err)
	}
	if noGo.Decision != "no-go" {
		t.Fatalf("engine mismatch decision=%q", noGo.Decision)
	}

	drain = &cm.ServingDrain{Format: servingDrainFormatFixture, Version: 1,
		ID: "0123456789abcdef0123456789abcdef", NodeID: follower.NodeID, Epoch: 1}
	sourceDuringDrain := evaluateServingDrainPreflight(ctx, cfg, endpoints, servingDrainPreflightOptions{
		ExpectedClusterID: leaderStatus.ClusterID,
		ExpectedEngine:    leaderStatus.Consensus,
		IgnoreDrainPolicy: true,
	})
	if sourceDuringDrain.Decision != "go" || len(sourceDuringDrain.Drains) != 1 {
		t.Fatalf("source quorum gate rejected an expected active drain: %+v", sourceDuringDrain)
	}
	if _, err := run(leaderStatus.Consensus, ""); err == nil {
		t.Fatal("undeclared drain was accepted")
	}
	if _, err := run(leaderStatus.Consensus, follower.NodeID); err != nil {
		t.Fatalf("declared drain rejected: %v", err)
	}
	drain = nil
	quorumDown.Store(true)
	encodedResult, err = run(leaderStatus.Consensus, "")
	if err == nil {
		t.Fatal("unavailable quorum status was accepted")
	}
	noGo = servingDrainPreflightResult{}
	if err := json.Unmarshal([]byte(encodedResult), &noGo); err != nil {
		t.Fatal(err)
	}
	quorumFailed := false
	for _, current := range noGo.Checks {
		if current.Name == "leader_quorum_read" && !current.OK {
			quorumFailed = true
		}
	}
	if noGo.Decision != "no-go" || !quorumFailed {
		t.Fatalf("quorum failure decision=%q checks=%+v", noGo.Decision, noGo.Checks)
	}
	quorumDown.Store(false)

	followerDown = true
	if _, err := run(leaderStatus.Consensus, ""); err == nil {
		t.Fatal("unreachable endpoint was accepted")
	}
}

const servingDrainFormatFixture = "compactfs-authority-serving-drain"

func TestServingDrainCLIPreflightParsesStrictSet(t *testing.T) {
	base := []string{"--config=", "--cluster-config", filepath.Join(t.TempDir(), "admin.json")}
	for name, extra := range map[string][]string{
		"duplicate member":  {"--expect-members", "meta-1,meta-1"},
		"space member":      {"--expect-members", " meta-1"},
		"empty member":      {"--expect-members", "meta-1,,meta-2"},
		"engine on begin":   {"begin", "--expect-engine", "weighted-raft"},
		"bad engine":        {"--expect-engine", "other"},
		"members on status": {"status", "--expect-members", "meta-1"},
	} {
		t.Run(name, func(t *testing.T) {
			args := append(append([]string{"drain"}, base...), extra...)
			if extra[0] == "begin" || extra[0] == "status" {
				args = append(append([]string{"drain"}, extra[0]), append(base, extra[1:]...)...)
			} else {
				args = append(append([]string{"drain", "preflight"}, base...), extra...)
			}
			var command Command
			if err := command.Init(args...); err == nil {
				t.Fatalf("args %q were accepted", args)
			}
		})
	}
}
