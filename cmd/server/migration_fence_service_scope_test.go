package server

import (
	"context"
	"encoding/json"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMigrationFenceScopedServiceRefusesBeforeDialOrRPC(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	var calls, httpRequests atomic.Int64
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "cluster", NodeID: "meta", Keys: map[string]cluster.Identity{"ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}}, Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
		calls.Add(1)
		var request authority.MigrationFenceRequest
		if method == authority.MethodMigrationFence {
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, err
			}
			return authority.MigrationAdminResult{Fence: &request.Fence}, nil
		}
		return authority.MigrationAdminResult{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close(context.Background())
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { httpRequests.Add(1); rpc.ServeHTTP(w, r) }))
	defer httpServer.Close()
	root := t.TempDir()
	configPath := filepath.Join(root, "admin.json")
	fencePath := filepath.Join(root, "fence.json")
	cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: "cluster", Incarnation: "inc", MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: "ak", SecretAccessKey: secret}
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	request := authority.MigrationFenceRequest{Fence: authority.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1, MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32), Destination: authority.MigrationEngine{Engine: authority.EngineHashiCorpRaft, Version: 1}, Source: authority.MigrationCut{Engine: authority.EngineWeightedRaft, EngineVersion: 1, ClusterID: "cluster", NodeID: "meta-a", Incarnation: "inc", Epoch: 1}}}
	encoded, err = json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fencePath, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{migrationRolloutIDEnv, migrationRolloutPhaseEnv, migrationRolloutAuthorityIDEnv, migrationRolloutNativeIDEnv, migrationRolloutMetaEvidenceEnv, migrationRolloutAuthEvidenceEnv} {
		t.Setenv(name, "")
	}
	for _, tc := range []struct{ name, scope, service string }{{"auth-omitted-default-meta", "auth", ""}, {"auth-explicit-meta", "auth", "meta"}, {"meta-explicit-auth", "meta", "auth"}, {"invalid-scope", "other", "meta"}} {
		for _, action := range []string{"fence", "clear", "status"} {
			t.Run(tc.name+"-"+action, func(t *testing.T) {
				t.Setenv(migrationRolloutAuthorityServiceEnv, tc.scope)
				args := []string{action, "--config=", "--cluster-config", configPath, "--server", httpServer.URL}
				if tc.service != "" {
					args = append(args, "--service", tc.service)
				}
				if action == "fence" {
					args = append(args, "--fence-file", fencePath)
				} else if action == "clear" {
					args = append(args, "--migration-id", strings.Repeat("1", 32))
				}
				var command migrationFenceCommand
				if err := command.Init(args...); err != nil {
					t.Fatal(err)
				}
				beforeCalls, beforeHTTP := calls.Load(), httpRequests.Load()
				var output strings.Builder
				if err := command.run(context.Background(), &output); err == nil || !strings.Contains(err.Error(), "must match rollout Authority service") {
					t.Errorf("mismatched scope reached remote operation or wrong rejection: %v", err)
				}
				if got := calls.Load() - beforeCalls; got != 0 {
					t.Errorf("mismatched scope sent %d authenticated RPCs", got)
				}
				if got := httpRequests.Load() - beforeHTTP; got != 0 {
					t.Errorf("mismatched scope dialed HTTP/WebSocket %d times", got)
				}
			})
		}
	}
	// Show that the counted endpoint and credentials work when the guard admits
	// the original default route, so zero-call negatives are not an offline peer.
	for _, scope := range []string{"", "meta"} {
		t.Setenv(migrationRolloutAuthorityServiceEnv, scope)
		command := migrationFenceCommand{action: "status", config: configPath, service: "meta", timeout: time.Second}
		var output strings.Builder
		if err := command.run(context.Background(), &output); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 2 || httpRequests.Load() != 2 {
		t.Fatalf("positive controls did not reach exactly two real RPCs: rpc=%d http=%d", calls.Load(), httpRequests.Load())
	}
}
