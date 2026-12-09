package clusterruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestStartedRollbackExecutorRequiresOneTargetEvidenceSource(t *testing.T) {
	_, intent := startedRollbackTestState()
	callback := func(context.Context) (MigrationStartedRollbackProof, error) {
		return MigrationStartedRollbackProof{}, nil
	}
	for name, executor := range map[string]*StartedRollbackExecutor{
		"neither":        {},
		"both callbacks": {TargetProof: callback, TargetCompletions: func(context.Context) ([]MigrationStartedRollbackTargetCompletion, error) { return nil, nil }},
		"callback and manifest maps": {
			TargetCompletions:           func(context.Context) ([]MigrationStartedRollbackTargetCompletion, error) { return nil, nil },
			TargetCompletionDirectories: map[string]string{},
			TargetIntentDirectories:     map[string]string{},
		},
		"proof and manifest maps": {
			TargetProof:                 callback,
			TargetCompletionDirectories: map[string]string{},
			TargetIntentDirectories:     map[string]string{},
		},
		"partial manifest maps": {TargetCompletionDirectories: map[string]string{}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := executor.targetProof(t.Context(), intent); err == nil {
				t.Fatal("ambiguous target evidence source was accepted")
			} else if !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("error=%v does not preserve proof classification", err)
			}
		})
	}
}

func TestStartedRollbackExecutorConsumesManifestCompletionDirectoryMaps(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	target, err := cm.LoadHashiCorpTargetManifest(cfg.HashiCorpTargetManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-started-rollback-executor-manifest-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	completionDirectories := make(map[string]string, len(target.Members))
	intentDirectories := make(map[string]string, len(target.Members))
	_, intent := startedRollbackTestState()
	// The started intent binds one aggregate post-stop inventory, and every
	// completion of the same stop set must carry that exact digest.
	inventoryDigest := intent.TargetStateDigest
	for i, member := range target.Members {
		completion, completionDirectory, intentDirectory := publishManifestBoundCompletion(t, root, target, member.NodeID, inventoryDigest, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 14, i, 0, 0, time.UTC))
		if completion.MemberID != member.NodeID {
			t.Fatalf("completion member=%q want=%q", completion.MemberID, member.NodeID)
		}
		completionDirectories[member.NodeID] = completionDirectory
		intentDirectories[member.NodeID] = intentDirectory
	}
	intent.Destination = cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1}
	executor := &StartedRollbackExecutor{
		Rollout:                     &MigrationRollout{cfg: cfg},
		TargetCompletionDirectories: completionDirectories,
		TargetIntentDirectories:     intentDirectories,
		TargetIdentity:              "target-manifest",
		PreStopFrontierSHA256:       strings.Repeat("3", 64),
	}
	proof, err := executor.targetProof(t.Context(), intent)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Target == nil || len(proof.Target.Members) != len(target.Members) {
		t.Fatalf("manifest-bound target proof=%+v", proof.Target)
	}
	for i, member := range target.Members {
		if proof.Target.Members[i].MemberID != member.NodeID || proof.Target.Members[i].Identity != member.Incarnation {
			t.Fatalf("proof member[%d]=%+v manifest member=%+v", i, proof.Target.Members[i], member)
		}
	}

	missing := make(map[string]string, len(completionDirectories)-1)
	for memberID, directory := range completionDirectories {
		if memberID != target.Members[0].NodeID {
			missing[memberID] = directory
		}
	}
	executor.TargetCompletionDirectories = missing
	if _, err := executor.targetProof(t.Context(), intent); err == nil {
		t.Fatal("manifest-bound completion map missing a member was accepted")
	} else if !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("missing-member error=%v does not preserve proof classification", err)
	}

	extra := make(map[string]string, len(completionDirectories)+1)
	for memberID, directory := range completionDirectories {
		extra[memberID] = directory
	}
	extra["foreign"] = completionDirectories[target.Members[0].NodeID]
	executor.TargetCompletionDirectories = extra
	if _, err := executor.targetProof(t.Context(), intent); err == nil {
		t.Fatal("manifest-bound completion map with an extra member was accepted")
	} else if !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("extra-member error=%v does not preserve proof classification", err)
	}

	executor.TargetCompletionDirectories = completionDirectories
	intent.Destination.Engine = cm.EngineWeightedRaft
	if _, err := executor.targetProof(t.Context(), intent); err == nil {
		t.Fatal("manifest-bound completion maps were accepted for weighted target")
	} else if !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("weighted target error=%v does not preserve proof classification", err)
	}
}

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
		Format: startedRollbackIntentFormat, ProtocolVersion: startedRollbackIntentVersion, OriginPhase: migrationRolloutPhaseTarget,
		MigrationID: migrationID, AuthorityMigrationID: manifest.MigrationID,
		NativeMigrationID: nativeManifest.MigrationID, Destination: cfg.Destination,
		SourceFenceSHA256: operation.FenceSHA256, OperationToken: operation.Token,
		OperationFenceSHA256: operation.FenceSHA256, TargetStateDigest: strings.Repeat("a", 64), TargetStableStateDigest: startedRollbackTestStableDigest,
		AuthorityDestinationSHA256: strings.Repeat("b", 64), AuthorityQuarantineSHA256: strings.Repeat("c", 64),
	}
	r := &MigrationRollout{cfg: cfg}
	if err := r.PrepareStartedRollbackIntent(t.Context(), intent); err != nil {
		t.Fatal(err)
	}

	checkpointPath := filepath.Join(filepath.Dir(cfg.StatePath), "started-rollback.checkpoint.json")
	allCompletions := []MigrationStartedRollbackTargetCompletion{
		startedRollbackTargetCompletion(t, "target-a", strings.Repeat("a", 64), intent.TargetStateDigest, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)),
		startedRollbackTargetCompletion(t, "target-b", strings.Repeat("b", 64), intent.TargetStateDigest, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 1, 0, 0, time.UTC)),
		startedRollbackTargetCompletion(t, "target-c", strings.Repeat("c", 64), intent.TargetStateDigest, intent.TargetStableStateDigest, time.Date(2026, 12, 6, 10, 2, 0, 0, time.UTC)),
	}
	missingMemberProof, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, "target-a", strings.Repeat("3", 64), allCompletions[:2])
	if err != nil {
		t.Fatal(err)
	}
	manifestCheck := &StartedRollbackExecutor{Rollout: r}
	state, exists, err := readMigrationRolloutState(cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read state for manifest check: exists=%t err=%v", exists, err)
	}
	if err := manifestCheck.validateTargetManifest(state, missingMemberProof); err == nil {
		t.Fatal("target proof missing a manifest member was accepted")
	}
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
		TargetIdentity:        "target-a",
		PreStopFrontierSHA256: strings.Repeat("3", 64),
		TargetCompletions: func(context.Context) ([]MigrationStartedRollbackTargetCompletion, error) {
			if !inOwnerDrain {
				t.Fatal("target proof ran outside owner drain")
			}
			return allCompletions, nil
		},
		QuarantineMember: func(_ context.Context, member MigrationStartedRollbackMemberProof) error {
			if !inOwnerDrain {
				t.Fatal("quarantine ran outside owner drain")
			}
			if member.MemberID == "target-b" && failedMember {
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
	if partial.Stage != startedRollbackStageQuarantine || !reflect.DeepEqual(partial.CompletedMemberIDs, []string{"target-a"}) {
		t.Fatalf("partial checkpoint=%+v", partial)
	}

	batchCalls := 0
	executor.QuarantineMembers = func(_ context.Context, members []MigrationStartedRollbackMemberProof) error {
		if !inOwnerDrain {
			t.Fatal("batch quarantine ran outside owner drain")
		}
		batchCalls++
		for _, member := range members {
			quarantined = append(quarantined, member.MemberID)
		}
		return nil
	}
	if err := executor.Run(t.Context()); err != nil {
		t.Fatalf("retry executor run: %v", err)
	}
	if !reflect.DeepEqual(quarantined, []string{"target-a", "target-b", "target-c"}) {
		t.Fatalf("quarantine callbacks=%v", quarantined)
	}
	if batchCalls != 1 {
		t.Fatalf("batch quarantine calls=%d want 1", batchCalls)
	}
	closed, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil {
		t.Fatal(err)
	}
	if closed.Stage != startedRollbackStageClosed || !reflect.DeepEqual(closed.CompletedMemberIDs, []string{"target-a", "target-b", "target-c"}) {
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
		TargetStateDigest: strings.Repeat("a", 64), TargetStableStateDigest: startedRollbackTestStableDigest, AuthorityDestinationSHA256: strings.Repeat("b", 64),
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
