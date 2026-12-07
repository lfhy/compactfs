package clusterruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
		TargetStateDigest: strings.Repeat("a", 64), AuthorityDestinationSHA256: strings.Repeat("b", 64),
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
