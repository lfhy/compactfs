package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationFenceCLIParsesActionsAndStrictFenceFile(t *testing.T) {
	root := t.TempDir()
	fencePath := filepath.Join(root, "fence.json")
	if err := os.WriteFile(fencePath, []byte(`{"fence":{"format":"compactfs-authority-migration-fence","format_version":1,"migration_id":"11111111111111111111111111111111","authority_migration_id":"22222222222222222222222222222222","native_migration_id":"33333333333333333333333333333333","destination":{"engine":"hashicorp-raft","engine_version":1},"source":{"engine":"weighted-raft","engine_version":1,"cluster_id":"cluster","node_id":"meta","incarnation":"inc","epoch":1,"last":0,"committed":0,"applied":0}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	var c Command
	if err := c.Init("migration-fence", "fence", "--config=", "--cluster-config", filepath.Join(root, "admin.json"), "--fence-file", fencePath, "--server", "http://127.0.0.1:1"); err != nil {
		t.Fatal(err)
	}
	if c.migrationFence == nil || c.migrationFence.action != "fence" || c.migrationFence.fenceFile != fencePath {
		t.Fatalf("unexpected fence command: %+v", c.migrationFence)
	}
	request, err := readMigrationFenceRequest(fencePath)
	if err != nil || request.Fence.MigrationID == "" {
		t.Fatalf("read fence request=%+v err=%v", request, err)
	}
	if _, err := readMigrationFenceRequest(filepath.Join(root, "bad.json")); err == nil {
		t.Fatal("missing fence file accepted")
	}
	if err := os.WriteFile(filepath.Join(root, "trailing.json"), []byte(`{"fence":{}} {}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readMigrationFenceRequest(filepath.Join(root, "trailing.json")); err == nil {
		t.Fatal("trailing JSON accepted")
	}
	if err := os.WriteFile(filepath.Join(root, "duplicate.json"), []byte(`{"fence":{},"fence":{}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readMigrationFenceRequest(filepath.Join(root, "duplicate.json")); err == nil {
		t.Fatal("duplicate JSON key accepted")
	}
	var gatewayCommand Command
	if err := gatewayCommand.Init("migration-fence", "status", "--config=", "--cluster-config", filepath.Join(root, "admin.json"), "--gw", "127.0.0.1:7420"); err != nil {
		t.Fatal(err)
	}
	if gatewayCommand.migrationFence.server != "http://127.0.0.1:7420" {
		t.Fatalf("gateway endpoint was not selected: %+v", gatewayCommand.migrationFence)
	}
	var authCommand Command
	if err := authCommand.Init("migration-fence", "status", "--config=", "--cluster-config", filepath.Join(root, "admin.json"), "--service", "auth", "--server", "http://127.0.0.1:7421"); err != nil {
		t.Fatal(err)
	}
	if authCommand.migrationFence.service != "auth" {
		t.Fatalf("auth service was not selected: %+v", authCommand.migrationFence)
	}
	for _, action := range []string{"clear", "status"} {
		var next Command
		args := []string{"migration-fence", action, "--config=", "--cluster-config", filepath.Join(root, "admin.json"), "--server", "http://127.0.0.1:1"}
		if action == "clear" {
			args = append(args, "--migration-id", "11111111111111111111111111111111")
		}
		if err := next.Init(args...); err != nil {
			t.Fatal(action, err)
		}
	}
}

func TestMigrationFenceCLIUsesAuthControlPathAndNode(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	var gotPath, gotPrincipal, gotMethod string
	root := t.TempDir()
	authIdentity := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "cluster", Incarnation: "inc",
		NodeID: clusterauth.NodeID, MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 1,
		Identities: map[string]cluster.Identity{"ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}},
		NodeKeys:   map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}},
	}
	authServer, err := clusterauth.NewServer(clusterauth.Config{
		Identity:  authIdentity,
		StatePath: filepath.Join(root, "auth.db"),
		Other: func(_ context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
			gotPrincipal, gotMethod = principal.ID, method
			var request authority.MigrationFenceRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, err
			}
			result := authority.MigrationAdminResult{Fence: &request.Fence, Status: authority.Status{ClusterID: "cluster"}}
			if os.Getenv("CPFS_MIGRATION_TEST_INCOMPLETE_PROOF") != "1" {
				result.ProofVersion = authority.MigrationProofVersion
				result.Quiesced = true
				result.StableCut = request.Fence.Source
				result.QuiesceEvidence, _ = json.Marshal(clusterauth.QuiesceProof{
					Version: clusterauth.QuiesceProofVersion, ClusterID: request.Fence.Source.ClusterID,
					NodeID: clusterauth.NodeID, Epoch: request.Fence.Source.Epoch,
					Incarnation: request.Fence.Source.Incarnation,
				})
			}
			return result, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authServer.Close(context.Background()) })
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		authServer.ServeHTTP(w, r)
	}))
	defer httpServer.Close()
	cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: "cluster", Incarnation: "inc", MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AccessKeyID: "ak", SecretAccessKey: secret}
	configPath := filepath.Join(root, "admin.json")
	rawCfg, _ := json.Marshal(cfg)
	if err := os.WriteFile(configPath, rawCfg, 0600); err != nil {
		t.Fatal(err)
	}
	evidencePath := filepath.Join(root, "auth-evidence.json")
	fencePath := filepath.Join(root, "fence.json")
	fence := authority.MigrationFenceRequest{Fence: authority.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1, MigrationID: "11111111111111111111111111111111", AuthorityMigrationID: "22222222222222222222222222222222", NativeMigrationID: "33333333333333333333333333333333", Destination: authority.MigrationEngine{Engine: "hashicorp-raft", Version: 1}, Source: authority.MigrationCut{Engine: "weighted-raft", EngineVersion: 1, ClusterID: "cluster", NodeID: "meta", Incarnation: "inc", Epoch: 1}}}
	encodedFence, _ := json.Marshal(fence)
	if err := os.WriteFile(fencePath, encodedFence, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(migrationRolloutPhaseEnv, "fencing")
	t.Setenv(migrationRolloutIDEnv, fence.Fence.MigrationID)
	t.Setenv(migrationRolloutAuthorityIDEnv, fence.Fence.AuthorityMigrationID)
	t.Setenv(migrationRolloutNativeIDEnv, fence.Fence.NativeMigrationID)
	t.Setenv(migrationRolloutAuthEvidenceEnv, evidencePath)
	c := &migrationFenceCommand{action: "fence", config: configPath, service: "auth", server: httpServer.URL, timeout: time.Second}
	c.fenceFile = fencePath
	var output strings.Builder
	if err := c.run(context.Background(), &output); err != nil {
		t.Fatal(err)
	}
	evidence, err := os.ReadFile(evidencePath)
	if err != nil {
		t.Fatal(err)
	}
	var wrapped clusterruntime.MigrationFenceEvidence
	if err := json.Unmarshal(evidence, &wrapped); err != nil {
		t.Fatalf("evidence=%q decode err=%v", evidence, err)
	}
	if wrapped.Format != clusterruntime.MigrationFenceEvidenceFormat || wrapped.Kind != clusterruntime.MigrationEvidenceKindAuth ||
		wrapped.Phase != clusterruntime.MigrationRolloutPhaseFence || wrapped.Response.Fence == nil ||
		wrapped.Response.Fence.MigrationID != fence.Fence.MigrationID {
		t.Fatalf("unexpected evidence wrapper=%+v", wrapped)
	}
	var stdout authority.MigrationAdminResult
	if err := json.Unmarshal([]byte(output.String()), &stdout); err != nil || stdout.Fence == nil || stdout.Fence.MigrationID != fence.Fence.MigrationID {
		t.Fatalf("stdout=%q result=%+v err=%v", output.String(), stdout, err)
	}
	if gotPath != "/v1/auth/control" || gotPrincipal != "operator" || gotMethod != authority.MethodMigrationFence {
		t.Fatalf("path=%q principal=%q method=%q", gotPath, gotPrincipal, gotMethod)
	}
	if err := os.Remove(evidencePath); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CPFS_MIGRATION_TEST_INCOMPLETE_PROOF", "1")
	if err := c.run(context.Background(), &output); err == nil {
		t.Fatal("incomplete rollout proof was accepted")
	}
	if _, err := os.Stat(evidencePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("incomplete rollout proof wrote evidence: %v", err)
	}
}

func TestMigrationFenceRolloutProofRejectsIncompleteResponse(t *testing.T) {
	fence := &authority.MigrationFence{Source: authority.MigrationCut{ClusterID: "cluster", NodeID: "meta", Incarnation: "inc", Epoch: 1}}
	if err := validateMigrationFenceRolloutResponse(authority.MigrationAdminResult{Fence: fence}, "auth"); err == nil {
		t.Fatal("incomplete rollout proof was accepted")
	}
	proof, err := json.Marshal(clusterauth.QuiesceProof{Version: clusterauth.QuiesceProofVersion, ClusterID: "cluster", NodeID: clusterauth.NodeID, Epoch: 1, Incarnation: "inc"})
	if err != nil {
		t.Fatal(err)
	}
	valid := authority.MigrationAdminResult{Fence: fence, ProofVersion: authority.MigrationProofVersion, Quiesced: true, StableCut: fence.Source, QuiesceEvidence: proof}
	if err := validateMigrationFenceRolloutResponse(valid, "auth"); err != nil {
		t.Fatalf("valid rollout proof rejected: %v", err)
	}
}

func TestMigrationFenceRolloutBindingRejectsMismatchedIdentity(t *testing.T) {
	t.Setenv(migrationRolloutPhaseEnv, "fencing")
	t.Setenv(migrationRolloutIDEnv, "expected-migration")
	fence := &authority.MigrationFence{MigrationID: "actual-migration"}
	if err := validateMigrationFenceRolloutBinding(fence, "auth", ""); err == nil {
		t.Fatal("mismatched rollout migration id was accepted")
	}
	t.Setenv(migrationRolloutIDEnv, "actual-migration")
	t.Setenv(migrationRolloutAuthEvidenceEnv, "/tmp/auth-evidence")
	if err := validateMigrationFenceRolloutBinding(fence, "auth", "/tmp/meta-evidence"); err == nil {
		t.Fatal("mismatched rollout evidence path was accepted")
	}
	t.Setenv(migrationRolloutPhaseEnv, "confirming")
	if err := validateMigrationFenceRolloutBinding(fence, "auth", ""); err == nil {
		t.Fatal("non-fencing rollout phase was accepted")
	}
}

func TestMigrationFenceEvidenceRejectsFinalSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target.json")
	link := filepath.Join(root, "evidence.json")
	if err := os.WriteFile(target, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if err := writeMigrationFenceEvidence(link, []byte("{}\n")); err == nil {
		t.Fatal("final symlink was accepted")
	}
	content, err := os.ReadFile(target)
	if err != nil || string(content) != "keep" {
		t.Fatalf("target content=%q err=%v", content, err)
	}
}

func TestMigrationFenceEvidenceRejectsAncestorSymlink(t *testing.T) {
	root := t.TempDir()
	realDir := filepath.Join(t.TempDir(), "real")
	if err := os.MkdirAll(realDir, 0700); err != nil {
		t.Fatal(err)
	}
	redirect := filepath.Join(root, "redirect")
	if err := os.Symlink(realDir, redirect); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	path := filepath.Join(redirect, "evidence.json")
	if err := writeMigrationFenceEvidence(path, []byte("{}\n")); err == nil {
		t.Fatal("ancestor symlink was accepted")
	}
	if _, err := os.Stat(filepath.Join(realDir, "evidence.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("redirect target was modified: %v", err)
	}
}

func TestMigrationFenceRejectsFinalSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target.json")
	link := filepath.Join(root, "fence.json")
	if err := os.WriteFile(target, []byte(`{"fence":{}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if _, err := readMigrationFenceRequest(link); err == nil {
		t.Fatal("final symlink was accepted")
	}
}

func TestMigrationFenceCLISendsAuthenticatedAdminRPC(t *testing.T) {
	const secret = "ssssssssssssssssssssssssssssssss"
	var gotMethod string
	var got authority.MigrationFenceRequest
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "cluster", NodeID: "meta",
		Keys: map[string]cluster.Identity{"ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}},
		Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			gotMethod = method
			if err := json.Unmarshal(raw, &got); err != nil {
				return nil, err
			}
			return authority.MigrationAdminResult{Fence: &got.Fence, Status: authority.Status{ClusterID: "cluster"}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close(context.Background())
	httpServer := httptest.NewServer(rpc)
	defer httpServer.Close()
	root := t.TempDir()
	cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: "cluster", Incarnation: "inc", MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: "ak", SecretAccessKey: secret}
	configPath := filepath.Join(root, "admin.json")
	rawCfg, _ := json.Marshal(cfg)
	if err := os.WriteFile(configPath, rawCfg, 0600); err != nil {
		t.Fatal(err)
	}
	fencePath := filepath.Join(root, "fence.json")
	fence := authority.MigrationFenceRequest{Fence: authority.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1, MigrationID: "11111111111111111111111111111111", AuthorityMigrationID: "22222222222222222222222222222222", NativeMigrationID: "33333333333333333333333333333333", Destination: authority.MigrationEngine{Engine: "hashicorp-raft", Version: 1}, Source: authority.MigrationCut{Engine: "weighted-raft", EngineVersion: 1, ClusterID: "cluster", NodeID: "meta", Incarnation: "inc", Epoch: 1}}}
	encoded, _ := json.Marshal(fence)
	if err := os.WriteFile(fencePath, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	// An omitted --server must use MetaServer from the authenticated identity.
	c := &migrationFenceCommand{action: "fence", config: configPath, fenceFile: fencePath, timeout: time.Second}
	var output strings.Builder
	if err := c.run(context.Background(), &output); err != nil {
		t.Fatal(err)
	}
	if gotMethod != authority.MethodMigrationFence || got.Fence.MigrationID != fence.Fence.MigrationID {
		t.Fatalf("method=%q request=%+v", gotMethod, got)
	}
	var result authority.MigrationAdminResult
	if err := json.Unmarshal([]byte(output.String()), &result); err != nil || result.Fence == nil {
		t.Fatalf("output=%q result=%+v err=%v", output.String(), result, err)
	}
}
