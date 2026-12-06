package clusterruntime

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestStartedRollbackExecutorRetriesFromDurableMemberCheckpoint(t *testing.T) {
	cfg, _, _ := newWeightedMigrationRolloutFixture(t)
	a := openStartedRollbackWeightedSource(t, cfg)
	manifest, err := cm.LoadAuthorityMigrationManifest(cfg.AuthoritySourceDirectory)
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	nativeManifest, err := readNativeMigrationManifest(cfg.NativeManifestPath)
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	targetManifest, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	migrationID := strings.Repeat("a", 32)
	operation, err := a.BeginMigrationOperation(t.Context(), migrationID, strings.Repeat("9", 64))
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	fence, ok := a.MigrationFence()
	if !ok {
		a.Close()
		t.Fatal("live begin fence missing")
	}
	liveBegin := cm.MigrationAdminResult{Status: a.Status(), Fence: &fence, Operation: &operation}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	state := migrationRolloutState{
		Format: migrationRolloutFormat, FormatVersion: migrationRolloutVersion,
		MigrationID: migrationID, Phase: migrationRolloutPhaseTarget,
		AuthorityMigrationID: manifest.MigrationID, NativeMigrationID: nativeManifest.MigrationID,
		HashiCorpTargetID: targetManifest.MigrationID, HashiCorpTargetDigest: targetManifest.TargetDigest,
		Destination: cfg.Destination, StartAttempted: true,
	}
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	intent := MigrationStartedRollbackIntent{
		MigrationID: migrationID, AuthorityMigrationID: manifest.MigrationID,
		NativeMigrationID: nativeManifest.MigrationID, Destination: cfg.Destination,
		SourceFenceSHA256: operation.FenceSHA256, OperationToken: operation.Token,
		OperationFenceSHA256: operation.FenceSHA256, TargetStateDigest: strings.Repeat("a", 64),
		AuthorityDestinationSHA256: strings.Repeat("b", 64), AuthorityQuarantineSHA256: strings.Repeat("c", 64),
	}
	r := &MigrationRollout{cfg: cfg}
	if err := r.PrepareStartedRollbackIntent(t.Context(), intent); err != nil {
		t.Fatal(err)
	}

	targetProof := startedRollbackExecutorTargetProof(intent)
	checkpointPath := filepath.Join(filepath.Dir(cfg.StatePath), "started-rollback.checkpoint.json")
	if err := r.RunStartedRollback(t.Context(), &StartedRollbackExecutor{Rollout: r, CheckpointPath: checkpointPath}); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("missing owner drain callback err=%v", err)
	}
	var quarantined []string
	failedMember := true
	inOwnerDrain := false
	ownerDrainCalls := 0
	executor := &StartedRollbackExecutor{
		Rollout: r, CheckpointPath: checkpointPath,
		OwnerDrain: func(ctx context.Context, got cm.MigrationOperation, run func(context.Context) error) error {
			if got != operation {
				t.Fatalf("owner drain operation=%+v want=%+v", got, operation)
			}
			ownerDrainCalls++
			inOwnerDrain = true
			defer func() { inOwnerDrain = false }()
			return run(ctx)
		},
		Begin: func(context.Context) (cm.MigrationAdminResult, error) {
			return liveBegin, errors.New("begin acknowledgement lost")
		},
		LiveStatus: func(context.Context) (cm.MigrationAdminResult, error) { return liveBegin, nil },
		OwnerProof: func(context.Context) (MigrationStartedRollbackProof, error) {
			if !inOwnerDrain {
				t.Fatal("owner proof ran outside owner drain")
			}
			return startedRollbackOwnerProof(intent), nil
		},
		TargetProof: func(context.Context) (MigrationStartedRollbackProof, error) {
			if !inOwnerDrain {
				t.Fatal("target proof ran outside owner drain")
			}
			return targetProof, nil
		},
		QuarantineMember: func(_ context.Context, member MigrationStartedRollbackMemberProof) error {
			if !inOwnerDrain {
				t.Fatal("quarantine ran outside owner drain")
			}
			if member.MemberID == "member-b" && failedMember {
				failedMember = false
				return errors.New("target member unavailable")
			}
			quarantined = append(quarantined, member.MemberID)
			return nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			if !inOwnerDrain {
				t.Fatal("End ran outside owner drain")
			}
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	}
	if err := executor.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "target member unavailable") {
		t.Fatalf("first executor run err=%v", err)
	}
	partial, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil {
		t.Fatal(err)
	}
	if partial.Stage != startedRollbackStageQuarantine || !reflect.DeepEqual(partial.CompletedMemberIDs, []string{"member-a"}) {
		t.Fatalf("partial checkpoint=%+v", partial)
	}

	if err := executor.Run(t.Context()); err != nil {
		t.Fatalf("retry executor run: %v", err)
	}
	if !reflect.DeepEqual(quarantined, []string{"member-a", "member-b"}) {
		t.Fatalf("quarantine callbacks=%v", quarantined)
	}
	closed, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil {
		t.Fatal(err)
	}
	if closed.Stage != startedRollbackStageClosed || !reflect.DeepEqual(closed.CompletedMemberIDs, []string{"member-a", "member-b"}) {
		t.Fatalf("closed checkpoint=%+v", closed)
	}
	current, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || current.StartedRollbackIntent == nil {
		t.Fatalf("state readback exists=%t err=%v state=%+v", exists, err, current)
	}
	if !current.StartedRollbackIntent.HoldStarted || !current.StartedRollbackIntent.HoldEnded {
		t.Fatalf("operation hold lifecycle=%+v", current.StartedRollbackIntent)
	}
	if ownerDrainCalls != 2 {
		t.Fatalf("owner drain calls=%d want 2", ownerDrainCalls)
	}
}

func TestStartedRollbackExecutorFinalizesEndedHoldThroughEndStatus(t *testing.T) {
	cfg, _, _ := newWeightedMigrationRolloutFixture(t)
	a := openStartedRollbackWeightedSource(t, cfg)
	operation, err := a.BeginMigrationOperation(t.Context(), strings.Repeat("a", 32), strings.Repeat("8", 64))
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err := a.EndMigrationOperation(t.Context(), operation); err != nil {
		a.Close()
		t.Fatal(err)
	}
	endedFence, ok := a.MigrationFence()
	if !ok || endedFence.OperationToken != "" {
		a.Close()
		t.Fatalf("ended source fence=%+v ok=%t", endedFence, ok)
	}
	endedResult := cm.MigrationAdminResult{Fence: &endedFence}
	if err := a.Close(); err != nil {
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
	targetManifest, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	state := migrationRolloutState{
		Format: migrationRolloutFormat, FormatVersion: migrationRolloutVersion,
		MigrationID: operation.MigrationID, Phase: migrationRolloutPhaseRoll,
		AuthorityMigrationID: authorityManifest.MigrationID, NativeMigrationID: nativeManifest.MigrationID,
		HashiCorpTargetID: targetManifest.MigrationID, HashiCorpTargetDigest: targetManifest.TargetDigest,
		Destination: cfg.Destination, StartAttempted: true, RollbackOriginPhase: migrationRolloutPhaseTarget,
	}
	intent := MigrationStartedRollbackIntent{
		Format: startedRollbackIntentFormat, ProtocolVersion: startedRollbackIntentVersion,
		OriginPhase: migrationRolloutPhaseTarget, MigrationID: operation.MigrationID,
		AuthorityMigrationID: authorityManifest.MigrationID, NativeMigrationID: nativeManifest.MigrationID,
		Destination: cfg.Destination, SourceFenceSHA256: operation.FenceSHA256,
		OperationToken: operation.Token, OperationFenceSHA256: operation.FenceSHA256,
		TargetStateDigest: strings.Repeat("a", 64), AuthorityDestinationSHA256: strings.Repeat("b", 64),
		AuthorityQuarantineSHA256: strings.Repeat("c", 64), HoldStarted: true, HoldEnded: true,
	}
	state.StartedRollbackIntent = &intent
	if err := writeMigrationRolloutState(cfg.StatePath, state); err != nil {
		t.Fatal(err)
	}
	checkpointPath := filepath.Join(filepath.Dir(cfg.StatePath), "started-rollback.checkpoint.json")
	targetDigest := strings.Repeat("d", 64)
	checkpoint := startedRollbackCheckpoint(intent, startedRollbackStageQuarantine, startedRollbackProofTarget, targetDigest, "member-a", "member-b")
	if err := writeMigrationStartedRollbackCheckpoint(checkpointPath, checkpoint); err != nil {
		t.Fatal(err)
	}

	ownerDrainCalls := 0
	endStatusCalls := 0
	executor := &StartedRollbackExecutor{
		Rollout: &MigrationRollout{cfg: cfg}, CheckpointPath: checkpointPath,
		OwnerDrain: func(ctx context.Context, got cm.MigrationOperation, run func(context.Context) error) error {
			if got != operation {
				t.Fatalf("owner drain operation=%+v want=%+v", got, operation)
			}
			ownerDrainCalls++
			return run(ctx)
		},
		EndStatus: func(context.Context) (cm.MigrationAdminResult, error) {
			endStatusCalls++
			return endedResult, nil
		},
	}
	if err := executor.Run(t.Context()); err != nil {
		t.Fatalf("ended hold executor run: %v", err)
	}
	closed, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil {
		t.Fatal(err)
	}
	if closed.Stage != startedRollbackStageClosed || !reflect.DeepEqual(closed.CompletedMemberIDs, []string{"member-a", "member-b"}) {
		t.Fatalf("closed checkpoint=%+v", closed)
	}
	current, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists || current.StartedRollbackIntent == nil || !current.StartedRollbackIntent.HoldEnded {
		t.Fatalf("ended state exists=%t err=%v state=%+v", exists, err, current)
	}
	if ownerDrainCalls != 1 || endStatusCalls != 1 {
		t.Fatalf("callback calls owner_drain=%d end_status=%d", ownerDrainCalls, endStatusCalls)
	}
	if err := executor.Run(t.Context()); err != nil {
		t.Fatalf("closed executor retry: %v", err)
	}
	if ownerDrainCalls != 1 || endStatusCalls != 1 {
		t.Fatalf("closed retry invoked callbacks owner_drain=%d end_status=%d", ownerDrainCalls, endStatusCalls)
	}
}

func startedRollbackExecutorTargetProof(intent MigrationStartedRollbackIntent) MigrationStartedRollbackProof {
	members := []MigrationStartedRollbackMemberProof{
		{MemberID: "member-a", Identity: "member-a-inc", Stopped: true, ExitEvidenceSHA256: strings.Repeat("5", 64)},
		{MemberID: "member-b", Identity: "member-b-inc", Stopped: true, ExitEvidenceSHA256: strings.Repeat("6", 64)},
	}
	memberIDs := []string{members[0].MemberID, members[1].MemberID}
	memberSetDigest, _ := MigrationStartedRollbackMemberSetSHA256(memberIDs)
	return MigrationStartedRollbackProof{
		Format: startedRollbackProofFormat, FormatVersion: startedRollbackProofVersion, Kind: startedRollbackProofTarget,
		MigrationID: intent.MigrationID, AuthorityMigrationID: intent.AuthorityMigrationID, NativeMigrationID: intent.NativeMigrationID,
		Destination: intent.Destination, OperationToken: intent.OperationToken,
		SourceFenceSHA256: intent.SourceFenceSHA256, OperationFenceSHA256: intent.OperationFenceSHA256,
		Target: &MigrationStartedRollbackTarget{
			TargetIdentity: "target-a", MemberSetSHA256: memberSetDigest, Stopped: true,
			PreStopFrontierSHA256: strings.Repeat("3", 64), PostStopInventorySHA256: strings.Repeat("4", 64),
			DestinationMapSHA256: intent.AuthorityDestinationSHA256, QuarantineMapSHA256: intent.AuthorityQuarantineSHA256,
			Members: members,
		},
	}
}
