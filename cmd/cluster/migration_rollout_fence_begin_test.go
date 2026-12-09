package clusterruntime

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestPrepareStartedRollbackArtifactsFenceBeginPublishesInstalledDigest(t *testing.T) {
	cfg, _, _ := newWeightedMigrationRolloutFixture(t)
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
		MigrationID: strings.Repeat("1", 32), Phase: migrationRolloutPhaseTarget,
		AuthorityMigrationID: authorityManifest.MigrationID, NativeMigrationID: nativeManifest.MigrationID,
		HashiCorpTargetID: target.MigrationID, HashiCorpTargetDigest: target.TargetDigest,
		Destination: cfg.Destination, StartAttempted: true,
	}
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	template := cm.NewMigrationFenceTemplate(state.MigrationID, state.AuthorityMigrationID, state.NativeMigrationID, state.Destination)
	installed := template
	installed.Source = cm.MigrationCut{Engine: cm.EngineHashiCorpRaft, EngineVersion: cm.EngineVersionV1,
		ClusterID: "target-cluster", NodeID: "meta-b", Incarnation: "target-incarnation",
		Epoch: 2, Last: 9, Committed: 9, Applied: 9, HeadHash: strings.Repeat("d", 64)}
	digest, err := cm.MigrationFenceSHA256(installed)
	if err != nil {
		t.Fatal(err)
	}
	operationPath := filepath.Join(filepath.Dir(cfg.StatePath), "fence-begin.operation.json")
	fenceBeginCalls, endCalls := 0, 0
	prep := StartedRollbackArtifactPreparationConfig{
		Rollout: cfgRolloutForTest(cfg), OperationPath: operationPath,
		TargetStateDigest: strings.Repeat("a", 64), TargetStableStateDigest: startedRollbackTestStableDigest, AuthorityDestinationSHA256: strings.Repeat("b", 64),
		AuthorityQuarantineSHA256: strings.Repeat("c", 64),
		FenceTemplate:             template,
		FenceBegin: func(_ context.Context, gotTemplate cm.MigrationFence, token string) (cm.MigrationAdminResult, error) {
			fenceBeginCalls++
			if gotTemplate != template {
				t.Fatalf("fence template drift: %+v", gotTemplate)
			}
			installedCopy := installed
			installedCopy.OperationToken = token
			operation := cm.MigrationOperation{MigrationID: installed.MigrationID, Token: token, FenceSHA256: digest}
			return cm.MigrationAdminResult{Fence: &installedCopy, Operation: &operation}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			endCalls++
			ended := installed
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	}
	operation, err := PrepareStartedRollbackArtifacts(t.Context(), prep)
	if err != nil {
		t.Fatalf("fence begin preparation: %v", err)
	}
	if operation.FenceSHA256 != digest || operation.Token == "" || fenceBeginCalls != 1 || endCalls != 0 {
		t.Fatalf("operation=%+v fenceCalls=%d endCalls=%d", operation, fenceBeginCalls, endCalls)
	}
	loaded, err := loadStartedRollbackOperationArtifact(operationPath)
	if err != nil || loaded != operation {
		t.Fatalf("published artifact=%+v err=%v want=%+v", loaded, err, operation)
	}
	current, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || current.StartedRollbackIntent == nil {
		t.Fatalf("intent exists=%t err=%v state=%+v", exists, err, current)
	}
	if current.StartedRollbackIntent.OperationToken != operation.Token || current.StartedRollbackIntent.SourceFenceSHA256 != digest {
		t.Fatalf("intent drift: %+v", current.StartedRollbackIntent)
	}
	if _, err := PrepareStartedRollbackArtifacts(t.Context(), prep); err != nil {
		t.Fatalf("fence begin retry: %v", err)
	}
	if fenceBeginCalls != 2 || endCalls != 0 {
		t.Fatalf("retry fenceCalls=%d endCalls=%d", fenceBeginCalls, endCalls)
	}
}
