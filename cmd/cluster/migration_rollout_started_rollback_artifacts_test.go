package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestPrepareStartedRollbackArtifactsBindsLiveAuthorityAndReusesToken(t *testing.T) {
	cfg, _, _ := newWeightedMigrationRolloutFixture(t)
	a := openStartedRollbackWeightedSource(t, cfg)
	defer a.Close()
	fence, ok := a.MigrationFence()
	if !ok {
		t.Fatal("live source fence missing")
	}
	fenceSHA, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := cm.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		t.Fatal(err)
	}
	nativeManifest, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	target, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		Format: migrationRolloutFormat, FormatVersion: migrationRolloutVersion,
		MigrationID: fence.MigrationID, Phase: migrationRolloutPhaseTarget,
		AuthorityMigrationID: authorityManifest.MigrationID, NativeMigrationID: nativeManifest.MigrationID,
		HashiCorpTargetID: target.MigrationID, HashiCorpTargetDigest: target.TargetDigest,
		Destination: cfg.Destination, StartAttempted: true,
	}
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	operationPath := filepath.Join(filepath.Dir(cfg.StatePath), "started-rollback.operation.json")
	beginCalls := 0
	begin := func(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
		beginCalls++
		if operation.FenceSHA256 != fenceSHA {
			t.Fatalf("operation fence=%q want=%q", operation.FenceSHA256, fenceSHA)
		}
		if operation.MigrationID != fence.MigrationID {
			t.Fatalf("operation migration=%q want=%q", operation.MigrationID, fence.MigrationID)
		}
		if err := ctx.Err(); err != nil {
			return cm.MigrationAdminResult{}, err
		}
		if _, err := a.BeginMigrationOperation(ctx, operation.MigrationID, operation.Token); err != nil {
			return cm.MigrationAdminResult{}, err
		}
		liveFence, ok := a.MigrationFence()
		if !ok {
			return cm.MigrationAdminResult{}, errors.New("live begin fence missing")
		}
		return cm.MigrationAdminResult{Status: a.Status(), Fence: &liveFence, Operation: &operation}, nil
	}
	prep := StartedRollbackArtifactPreparationConfig{
		Rollout: cfgRolloutForTest(cfg), OperationPath: operationPath, FenceSHA256: fenceSHA,
		TargetStateDigest: strings.Repeat("a", 64), TargetStableStateDigest: startedRollbackTestStableDigest, AuthorityDestinationSHA256: strings.Repeat("b", 64),
		AuthorityQuarantineSHA256: strings.Repeat("c", 64), Begin: begin,
	}
	operation, err := PrepareStartedRollbackArtifacts(t.Context(), prep)
	if err != nil {
		t.Fatalf("prepare artifacts: %v", err)
	}
	defer func() { _ = a.EndMigrationOperation(context.Background(), operation) }()
	if beginCalls != 1 || operation.Token == "" {
		t.Fatalf("begin calls=%d operation=%+v", beginCalls, operation)
	}
	loaded, err := loadStartedRollbackOperationArtifact(operationPath)
	if err != nil || loaded != operation {
		t.Fatalf("operation artifact loaded=%+v err=%v want=%+v", loaded, err, operation)
	}
	current, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || current.StartedRollbackIntent == nil {
		t.Fatalf("durable intent exists=%t err=%v state=%+v", exists, err, current)
	}
	if !current.StartedRollbackIntent.HoldStarted || current.Phase != migrationRolloutPhaseRoll {
		t.Fatalf("durable intent was not bound: %+v", current.StartedRollbackIntent)
	}
	if _, err := PrepareStartedRollbackArtifacts(t.Context(), prep); err != nil {
		t.Fatalf("idempotent artifact retry: %v", err)
	}
	if beginCalls != 2 {
		t.Fatalf("retry begin calls=%d want=2", beginCalls)
	}
	if err := os.Chmod(operationPath, 0600); err != nil {
		t.Fatal(err)
	}
}

func cfgRolloutForTest(cfg MigrationRolloutConfig) *MigrationRollout {
	return &MigrationRollout{cfg: cfg}
}

func TestPrepareStartedRollbackArtifactsFromAuthorityBindsRollbackInventoryDigest(t *testing.T) {
	f, rollout, inventory := syntheticOpenedWholeRootRollbackFixture(t)
	if err := cm.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetRollbackInventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	state, exists, err := readMigrationRolloutState(f.cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read rollout state exists=%t err=%v", exists, err)
	}
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID,
		Destination: state.Destination,
		Source:      cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: 1, ClusterID: "prepare-authority", NodeID: "meta-a", Incarnation: "inc-1", Epoch: 1, Last: 7, Committed: 7, Applied: 7, HeadHash: strings.Repeat("a", 64)},
	}
	fenceSHA, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	clusterID := fence.Source.ClusterID
	var active cm.MigrationOperation
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: clusterID, NodeID: "authority", PingInterval: time.Hour,
		Keys: map[string]cluster.Identity{"admin": {Principal: "admin", SecretAccessKey: strings.Repeat("s", 32), Roles: []string{"admin"}}},
		Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			switch method {
			case cm.MethodMigrationStatus:
				current := fence
				if active.Token != "" {
					current.OperationToken = active.Token
				}
				result := cm.MigrationAdminResult{Fence: &current}
				if active.Token != "" {
					copy := active
					result.Operation = &copy
				}
				return result, nil
			case cm.MethodMigrationOperationBegin, cm.MethodMigrationFenceBegin:
				var request cm.MigrationOperationBeginRequest
				if method == cm.MethodMigrationFenceBegin {
					var fenceRequest cm.MigrationFenceBeginRequest
					if err := json.Unmarshal(raw, &fenceRequest); err != nil {
						return nil, err
					}
					request = cm.MigrationOperationBeginRequest{MigrationID: fenceRequest.MigrationID, Token: fenceRequest.Token}
				} else if err := json.Unmarshal(raw, &request); err != nil {
					return nil, err
				}
				active = cm.MigrationOperation{MigrationID: request.MigrationID, Token: request.Token, FenceSHA256: fenceSHA}
				current := fence
				current.OperationToken = active.Token
				copy := active
				return cm.MigrationAdminResult{Fence: &current, Operation: &copy}, nil
			default:
				return nil, fmt.Errorf("unexpected Authority method %q", method)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() { httpServer.Close(); _ = server.Close(context.Background()) })
	authority := MigrationAuthorityOperationRPC{Endpoint: httpServer.URL, RPC: cluster.RPCClientConfig{ClusterID: clusterID, NodeID: "authority", AccessKeyID: "admin", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour}}
	operationPath := filepath.Join(filepath.Dir(f.cfg.StatePath), "started-rollback-operation.json")
	operation, err := rollout.PrepareStartedRollbackArtifactsFromAuthority(t.Context(), operationPath, authority)
	if err != nil {
		t.Fatalf("prepare from live Authority: %v", err)
	}
	wantDigest, err := cm.HashiCorpTargetStateInventorySHA256(f.target, inventory)
	if err != nil {
		t.Fatal(err)
	}
	state, exists, err = readMigrationRolloutState(f.cfg.StatePath)
	if err != nil || !exists || state.StartedRollbackIntent == nil {
		t.Fatalf("prepared state exists=%t err=%v state=%+v", exists, err, state)
	}
	if state.StartedRollbackIntent.TargetStateDigest != wantDigest || state.StartedRollbackIntent.TargetStateDigest == f.target.TargetDigest {
		t.Fatalf("target state digest=%q want inventory digest=%q target manifest digest=%q", state.StartedRollbackIntent.TargetStateDigest, wantDigest, f.target.TargetDigest)
	}
	if operation.FenceSHA256 != fenceSHA || active != operation {
		t.Fatalf("operation=%+v active=%+v fence_sha=%q want=%q", operation, active, operation.FenceSHA256, fenceSHA)
	}
}

func TestStartedRollbackRejectsTargetRuntimeConfigsBeforeAuthorityStatus(t *testing.T) {
	f, _, _ := syntheticOpenedWholeRootRollbackFixture(t)
	paths := make(map[string]string, len(f.target.Members))
	for _, member := range f.target.Members {
		paths[member.NodeID] = filepath.Join(filepath.Dir(f.cfg.StatePath), "missing-runtime-"+member.NodeID+".json")
	}
	f.cfg.HashiCorpTargetRuntimeConfigPaths = paths
	f.cfg.HashiCorpTargetRuntimeConfigsRequired = true
	rollout := cfgRolloutForTest(f.cfg)
	operationPath := filepath.Join(filepath.Dir(f.cfg.StatePath), "started-rollback-operation.json")
	authority := MigrationAuthorityOperationRPC{
		Endpoint: "http://127.0.0.1:1",
		RPC:      cluster.RPCClientConfig{ClusterID: f.target.ClusterID, NodeID: "meta", AccessKeyID: "admin", SecretAccessKey: strings.Repeat("s", 32)},
	}
	_, err := rollout.PrepareStartedRollbackArtifactsFromAuthority(t.Context(), operationPath, authority)
	if err == nil || !strings.Contains(err.Error(), "validate target runtime configs") {
		t.Fatalf("missing runtime configs were not rejected before Authority status: %v", err)
	}
	if strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("runtime config validation reached the Authority endpoint: %v", err)
	}
	if _, err := os.Lstat(operationPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("runtime config failure published an operation artifact: %v", err)
	}
}

func TestStartedRollbackBaselineInventoryFallsBackToCompletedTargetInventory(t *testing.T) {
	f, rollout, inventory := syntheticOpenedWholeRootRollbackFixture(t)
	if _, err := os.Lstat(f.cfg.HashiCorpTargetRollbackInventoryPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fixture unexpectedly has a rollback inventory: %v", err)
	}
	got, path, err := rollout.startedRollbackBaselineInventory(f.target)
	if err != nil {
		t.Fatalf("baseline without a rollback inventory: %v", err)
	}
	if path != f.cfg.HashiCorpTargetInventoryPath {
		t.Fatalf("baseline path=%q want completed target inventory %q", path, f.cfg.HashiCorpTargetInventoryPath)
	}
	want, err := cm.HashiCorpTargetStateInventorySHA256(f.target, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if digest, err := cm.HashiCorpTargetStateInventorySHA256(f.target, got); err != nil || digest != want {
		t.Fatalf("fallback digest=%q want=%q err=%v", digest, want, err)
	}
	if err := cm.PublishHashiCorpTargetStateInventory(f.cfg.HashiCorpTargetRollbackInventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	if _, path, err := rollout.startedRollbackBaselineInventory(f.target); err != nil || path != f.cfg.HashiCorpTargetRollbackInventoryPath {
		t.Fatalf("rollback inventory did not take precedence: path=%q err=%v", path, err)
	}
}
