package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestMigrationRolloutProductionPreflightChainRejectsLoopbackTarget binds the
// product CLI production gate to its three pre-Stop inputs: an admin source
// config, a live source quorum response, and an effective target runtime
// config map. The source is healthy, so failure must come from the target
// production address policy before any rollout state or external lifecycle
// command is created.
func TestMigrationRolloutProductionPreflightChainRejectsLoopbackTarget(t *testing.T) {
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
	handler := newMetaMigrationAdminHandlerWithOwnerDrain(leaderAuthority, files, nil)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: leaderStatus.ClusterID, NodeID: "meta",
		Keys: keys, Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rpc.Close(context.Background()) })
	httpServer := httptest.NewServer(rpc)
	t.Cleanup(httpServer.Close)

	root := t.TempDir()
	sourceConfig := filepath.Join(root, "source-admin.json")
	encoded, err := json.Marshal(cluster.Config{
		Version: cluster.ProtocolVersion, Role: "admin", ClusterID: leaderStatus.ClusterID,
		Incarnation: "admin-inc", MetaNodeID: "meta", MetaServer: httpServer.URL,
		MetaServers: []string{httpServer.URL}, AccessKeyID: "admin-ak", SecretAccessKey: secret,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sourceConfig, encoded, 0o600); err != nil {
		t.Fatal(err)
	}

	manifest := cm.AuthorityMigrationManifest{
		Source: cm.MigrationCut{
			ClusterID: leaderStatus.ClusterID,
			Engine:    cm.EngineID(leaderStatus.Consensus),
		},
	}
	// A syntactically valid but loopback target config must be rejected by the
	// target production address gate inside the same product CLI assembly. No
	// rollout state or external lifecycle command is involved.
	targetConfig := filepath.Join(root, "target.json")
	target := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "meta", ClusterID: "target-cluster",
		Incarnation: "target-inc", MetaNodeID: "meta-1", NodeID: "meta-1", ReplicaID: "meta-1", ReplicaAccessKeyID: "meta-1", ReplicaSecretAccessKey: secret,
		MetaServer:  "http://127.0.0.1:17410",
		MetaServers: []string{"http://127.0.0.1:17410"},
		Identities:  map[string]cluster.Identity{"meta-1": {Principal: "meta-1", SecretAccessKey: secret, Roles: []string{"meta"}}},
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "target-group", Generation: 1, Engine: "hashicorp-raft",
			Members: []cluster.ConsensusMember{{ID: "meta-1", Endpoint: "http://127.0.0.1:17410", Weight: 1, Priority: 1}},
			Hashicorp: &cluster.HashicorpConsensusConfig{
				GroupID: "target-group", Generation: 1, Bind: "127.0.0.1:17411",
				Advertise: "127.0.0.1:17411", ServerName: "meta-1",
				CAFile:           filepath.Join(root, "ca.pem"),
				CertificateFile:  filepath.Join(root, "meta-1.pem"),
				PrivateKeyFile:   filepath.Join(root, "meta-1.key"),
				Members:          []cluster.HashicorpConsensusMember{{ID: "meta-1", Address: "127.0.0.1:17411"}},
				PeerCertificates: map[string]string{"meta-1": strings.Repeat("a", 64)},
			},
		},
	}
	raw, err := json.Marshal(target)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetConfig, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	mapPath := filepath.Join(root, "target-runtime-configs.json")
	mapRaw, err := json.Marshal(map[string]string{"meta-1": targetConfig})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mapPath, mapRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	loaded, err := loadHashiCorpTargetRuntimeConfigs(mapPath)
	if err != nil {
		t.Fatalf("load target runtime config map: %v", err)
	}
	if len(loaded) != 1 || loaded["meta-1"] != targetConfig {
		t.Fatalf("target runtime map=%v", loaded)
	}
	statePath := filepath.Join(root, "rollout-state.json")
	externalHelper := filepath.Join(root, "external-helper.sh")
	if err := os.WriteFile(externalHelper, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	commandJSON, err := json.Marshal([]string{externalHelper})
	if err != nil {
		t.Fatal(err)
	}
	targetStatePath := filepath.Join(root, "target-state-dirs.json")
	if err := os.WriteFile(targetStatePath, []byte(`{"meta-1":"`+filepath.Join(root, "authority-meta-1")+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	authorityDestinationPath := filepath.Join(root, "authority-destinations.json")
	if err := os.WriteFile(authorityDestinationPath, []byte(`{"meta-1":"`+filepath.Join(root, "authority-meta-1")+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	conversionReceipt := filepath.Join(root, "conversion-receipt.json")
	if err := os.WriteFile(conversionReceipt, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	authorityQuarantinePath := filepath.Join(root, "authority-quarantines.json")
	if err := os.WriteFile(authorityQuarantinePath, []byte(`{"meta-1":"`+filepath.Join(root, "authority-quarantine-meta-1")+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cliArgs := migrationRolloutCLIArgs(t, string(commandJSON))
	// The shared fixture includes Auth evidence; the CLI's Meta-scoped policy
	// requires removing it once --authority-service=meta is selected.
	for i := 0; i < len(cliArgs); {
		if cliArgs[i] == "--auth-quiesce-evidence" {
			cliArgs = append(cliArgs[:i], cliArgs[i+2:]...)
			continue
		}
		i++
	}
	cliArgs = append(cliArgs,
		"--state", statePath,
		"--authority-service", "meta",
		"--hashicorp-target-state-dirs", targetStatePath,
		"--hashicorp-authority-destination-dirs", authorityDestinationPath,
		"--hashicorp-authority-quarantine-dirs", authorityQuarantinePath,
		"--hashicorp-conversion-receipt", conversionReceipt)
	cliArgs = append(cliArgs,
		"--hashicorp-target-runtime-configs", mapPath,
		"--hashicorp-target-runtime-configs-required",
		"--hashicorp-target-production-preflight",
		"--source-authority-config", sourceConfig)
	cmd := &Command{}
	if err := cmd.Init(cliArgs...); err != nil {
		t.Fatalf("product CLI rejected the production chain flags: %v", err)
	}
	chain := cmd.migrationRollout
	if chain == nil || !chain.hashicorpTargetProductionPreflight ||
		!chain.hashicorpTargetRuntimeConfigsRequired ||
		chain.hashicorpTargetRuntimeConfigs != mapPath || chain.sourceAuthorityConfig != sourceConfig {
		t.Fatalf("production CLI chain inputs lost: %+v", chain)
	}
	if err := chain.checkSourceAuthorityQuorum(ctx, manifest); err != nil {
		t.Fatalf("live source quorum gate rejected a healthy source: %v", err)
	}
	rollout, err := chain.newRollout()
	if err != nil {
		t.Fatalf("construct production rollout from CLI args: %v", err)
	}
	if _, err := rollout.Preflight(ctx); err == nil {
		t.Fatal("loopback target production config was accepted by the CLI chain")
	}
	if _, statErr := os.Stat(statePath); !os.IsNotExist(statErr) {
		t.Fatalf("production preflight chain created rollout state: %v", statErr)
	}
}
