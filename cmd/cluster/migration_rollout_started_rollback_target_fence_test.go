package clusterruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// startedRollbackFenceTestFixture builds a stopped HashiCorp-target fixture:
// a durable intent bound to an exact fence carrying the operation token, one
// target completion, and an owner_drained checkpoint written the way the live
// owner step would have left it before the coordinator crash.
type startedRollbackFenceTestFixture struct {
	root       string
	rollout    *MigrationRollout
	cfg        MigrationRolloutConfig
	statePath  string
	fence      cm.MigrationFence
	intent     MigrationStartedRollbackIntent
	completion MigrationStartedRollbackTargetCompletion
	proof      MigrationStartedRollbackProof
	frontier   string
}

func newStartedRollbackFenceTestFixture(t *testing.T) *startedRollbackFenceTestFixture {
	t.Helper()
	root := t.TempDir()
	cfg := newMigrationRolloutFixture(t)
	cfg.AuthorityService = "meta"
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
	token := strings.Repeat("e", 64)
	fence := cm.NewMigrationFenceTemplate(strings.Repeat("a", 32), authorityManifest.MigrationID, nativeManifest.MigrationID, cfg.Destination)
	fence.Source = authorityManifest.Source
	fence.OperationToken = token
	fenceSHA, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	state, intent := startedRollbackTestState()
	state.FormatVersion = migrationRolloutScopedVersion
	state.MigrationID, state.AuthorityMigrationID, state.NativeMigrationID = fence.MigrationID, fence.AuthorityMigrationID, fence.NativeMigrationID
	state.Destination = fence.Destination
	intent.MigrationID, intent.AuthorityMigrationID, intent.NativeMigrationID = fence.MigrationID, fence.AuthorityMigrationID, fence.NativeMigrationID
	intent.Destination = fence.Destination
	intent.SourceFenceSHA256, intent.OperationFenceSHA256, intent.OperationToken = fenceSHA, fenceSHA, token
	intent.HoldStarted = true
	state.StartedRollbackIntent = &intent
	state.AuthorityService = "meta"
	state.HashiCorpTargetID = target.MigrationID
	state.HashiCorpTargetDigest = target.TargetDigest
	statePath := cfg.StatePath
	if err := writeMigrationRolloutState(statePath, state); err != nil {
		t.Fatal(err)
	}
	frontier := strings.Repeat("3", 64)
	completion := startedRollbackTargetCompletion(t, "member-a", intent.TargetStateDigest, strings.Repeat("f", 64), intent.TargetStableStateDigest, time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC))
	proof, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, "target-a", frontier, []MigrationStartedRollbackTargetCompletion{completion})
	if err != nil {
		t.Fatal(err)
	}
	return &startedRollbackFenceTestFixture{
		root: root, rollout: &MigrationRollout{cfg: cfg}, cfg: cfg, statePath: statePath, fence: fence,
		intent: intent, completion: completion, proof: proof, frontier: frontier,
	}
}

// closeSourceDirectory removes the weighted source bbolt directory before
// offline recovery. A checkpoint write that reopens the live source authority
// fails here; the stopped-target fence path must not touch it.
func (f *startedRollbackFenceTestFixture) closeSourceDirectory(t *testing.T) {
	t.Helper()
	if err := os.Rename(f.cfg.AuthoritySourceDirectory, f.cfg.AuthoritySourceDirectory+".closed"); err != nil {
		t.Fatal(err)
	}
}

func (f *startedRollbackFenceTestFixture) writeOwnerDrainedCheckpoint(t *testing.T, path string) {
	t.Helper()
	checkpoint := MigrationStartedRollbackCheckpoint{
		Format: startedRollbackCheckpointFormat, FormatVersion: startedRollbackCheckpointVersion,
		Stage:       startedRollbackStageOwnerDrained,
		MigrationID: f.intent.MigrationID, AuthorityMigrationID: f.intent.AuthorityMigrationID, NativeMigrationID: f.intent.NativeMigrationID,
		Destination:       f.intent.Destination,
		OperationToken:    f.intent.OperationToken,
		SourceFenceSHA256: f.intent.SourceFenceSHA256, OperationFenceSHA256: f.intent.OperationFenceSHA256,
		ProofKind: startedRollbackProofOwner, ProofSHA256: strings.Repeat("9", 64),
	}
	raw, err := EncodeMigrationStartedRollbackCheckpoint(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f *startedRollbackFenceTestFixture) assertStage(t *testing.T, path, stage string) {
	t.Helper()
	checkpoint, err := LoadMigrationStartedRollbackCheckpoint(path)
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.Stage != stage {
		t.Fatalf("checkpoint stage=%q want %q", checkpoint.Stage, stage)
	}
}

// TestStartedRollbackTargetFenceCheckpointRecovery covers the offline
// stopped-target recovery surface: advancing only from owner_drained against
// the exact fence replicated to stopped HashiCorp roots, idempotent retries,
// and fail-closed behavior for a different fence or proof.
func TestStartedRollbackTargetFenceCheckpointRecovery(t *testing.T) {
	ctx := context.Background()
	fixture := newStartedRollbackFenceTestFixture(t)
	checkpointPath := filepath.Join(fixture.root, "checkpoint-direct.json")
	fixture.writeOwnerDrainedCheckpoint(t, checkpointPath)
	fixture.closeSourceDirectory(t)

	digest, err := fixture.rollout.ValidateStartedRollbackProofFromFence(ctx, fixture.proof, fixture.fence)
	if err != nil {
		t.Fatalf("validate target proof from stopped fence: %v", err)
	}
	wantDigest, err := MigrationStartedRollbackProofSHA256(fixture.proof)
	if err != nil {
		t.Fatal(err)
	}
	if digest != wantDigest {
		t.Fatalf("proof digest=%s want %s", digest, wantDigest)
	}
	changedFence := fixture.fence
	changedFence.OperationToken = strings.Repeat("0", 64)
	if _, err := fixture.rollout.ValidateStartedRollbackProofFromFence(ctx, fixture.proof, changedFence); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("changed fence accepted: %v", err)
	}

	if err := fixture.rollout.PersistStartedRollbackTargetProofCheckpointFromFence(ctx, checkpointPath, fixture.proof, fixture.fence); err != nil {
		t.Fatalf("persist target checkpoint from stopped fence: %v", err)
	}
	fixture.assertStage(t, checkpointPath, startedRollbackStageTargetStopped)
	if err := fixture.rollout.PersistStartedRollbackTargetProofCheckpointFromFence(ctx, checkpointPath, fixture.proof, fixture.fence); err != nil {
		t.Fatalf("idempotent target checkpoint retry: %v", err)
	}
	if err := fixture.rollout.PersistStartedRollbackTargetProofCheckpointFromFence(ctx, checkpointPath, fixture.proof, changedFence); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("target checkpoint retry accepted a changed fence: %v", err)
	}
	otherProof := fixture.proof
	otherTarget := *fixture.proof.Target
	otherTarget.TargetIdentity = "target-b"
	otherProof.Target = &otherTarget
	if err := fixture.rollout.PersistStartedRollbackTargetProofCheckpointFromFence(ctx, checkpointPath, otherProof, fixture.fence); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("target checkpoint retry accepted a different proof: %v", err)
	}
	fixture.assertStage(t, checkpointPath, startedRollbackStageTargetStopped)
}

// TestStartedRollbackRetainedTargetProofFromFence verifies the crash lane that
// retained a target proof before the checkpoint write: recovery rebuilds the
// proof from stopped-target completions, requires the canonical digest, and
// refuses drifted completion evidence without advancing the checkpoint.
func TestStartedRollbackRetainedTargetProofFromFence(t *testing.T) {
	ctx := context.Background()
	fixture := newStartedRollbackFenceTestFixture(t)
	checkpointPath := filepath.Join(fixture.root, "checkpoint-retained.json")
	fixture.writeOwnerDrainedCheckpoint(t, checkpointPath)
	fixture.closeSourceDirectory(t)
	proofPath := filepath.Join(fixture.root, "target-proof.json")
	if err := RetainStartedRollbackProof(ctx, proofPath, fixture.proof); err != nil {
		t.Fatalf("retain target proof: %v", err)
	}

	drifted := fixture.completion
	drifted.Completion.TargetStateInventorySHA256 = strings.Repeat("b", 64)
	if err := fixture.rollout.AdvanceStartedRollbackRetainedTargetProofCheckpointFromFence(ctx, checkpointPath, proofPath, "target-a", fixture.frontier, []MigrationStartedRollbackTargetCompletion{drifted}, fixture.fence); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("drifted completions accepted: %v", err)
	}
	fixture.assertStage(t, checkpointPath, startedRollbackStageOwnerDrained)

	changedFence := fixture.fence
	changedFence.OperationToken = strings.Repeat("0", 64)
	if err := fixture.rollout.AdvanceStartedRollbackRetainedTargetProofCheckpointFromFence(ctx, checkpointPath, proofPath, "target-a", fixture.frontier, []MigrationStartedRollbackTargetCompletion{fixture.completion}, changedFence); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("drifted fence accepted: %v", err)
	}
	fixture.assertStage(t, checkpointPath, startedRollbackStageOwnerDrained)

	if err := fixture.rollout.AdvanceStartedRollbackRetainedTargetProofCheckpointFromFence(ctx, checkpointPath, proofPath, "target-a", fixture.frontier, []MigrationStartedRollbackTargetCompletion{fixture.completion}, fixture.fence); err != nil {
		t.Fatalf("advance retained target proof from stopped fence: %v", err)
	}
	fixture.assertStage(t, checkpointPath, startedRollbackStageTargetStopped)
	if err := fixture.rollout.AdvanceStartedRollbackRetainedTargetProofCheckpointFromFence(ctx, checkpointPath, proofPath, "target-a", fixture.frontier, []MigrationStartedRollbackTargetCompletion{fixture.completion}, fixture.fence); err != nil {
		t.Fatalf("idempotent retained target proof retry: %v", err)
	}
	fixture.assertStage(t, checkpointPath, startedRollbackStageTargetStopped)
}
