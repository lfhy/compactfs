package clusterruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestPrepareStartedRollbackOwnerProofRetainsExactEvidence(t *testing.T) {
	root := t.TempDir()
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1},
		Source:      cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: "owner-proof", NodeID: "meta-a", Incarnation: "inc-1", Epoch: 1, Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("d", 32)},
	}
	fenceSHA, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("e", 64)
	fence.OperationToken = token
	operation := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: fenceSHA}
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
	statePath := filepath.Join(root, "rollout.json")
	if err := writeMigrationRolloutState(statePath, state); err != nil {
		t.Fatal(err)
	}
	cfg := MigrationRolloutConfig{
		StatePath: statePath, AuthoritySourceDirectory: filepath.Join(root, "authority"),
		MetaQuiesceEvidencePath: filepath.Join(root, "meta-fence.json"), AuthQuiesceEvidencePath: filepath.Join(root, "auth-fence.json"), NativeDrainEvidencePath: filepath.Join(root, "native.json"),
		Destination: fence.Destination, AuthorityService: "meta",
	}
	r := &MigrationRollout{cfg: cfg}
	evidence := json.RawMessage(`{"incarnation":"inc-1","sequence":7}`)
	result := cm.MigrationAdminResult{Fence: &fence, Operation: &operation, Quiesced: true, ProofVersion: cm.MigrationProofVersion, QuiesceEvidence: evidence}
	proof, err := PrepareStartedRollbackOwnerProof(context.Background(), StartedRollbackOwnerProofConfig{Rollout: r, EvidencePath: filepath.Join(root, "owner-evidence.json"), AuthorityService: "meta", OwnerIdentity: "meta-a", OwnerIncarnation: "inc-1", Result: result})
	if err != nil {
		t.Fatalf("prepare owner proof: %v", err)
	}
	sum := sha256.Sum256(evidence)
	if proof.Owner == nil || proof.Owner.QuiesceEvidenceSHA256 != hex.EncodeToString(sum[:]) || proof.OperationToken != token {
		t.Fatalf("owner proof=%+v", proof)
	}
	if _, err := PrepareStartedRollbackOwnerProof(context.Background(), StartedRollbackOwnerProofConfig{Rollout: r, EvidencePath: filepath.Join(root, "owner-evidence.json"), AuthorityService: "meta", OwnerIdentity: "meta-a", OwnerIncarnation: "inc-1", Result: result}); err != nil {
		t.Fatalf("idempotent owner proof retry: %v", err)
	}
	changed := result
	changed.QuiesceEvidence = json.RawMessage(`{"incarnation":"inc-1","sequence":8}`)
	if _, err := PrepareStartedRollbackOwnerProof(context.Background(), StartedRollbackOwnerProofConfig{Rollout: r, EvidencePath: filepath.Join(root, "owner-evidence.json"), AuthorityService: "meta", OwnerIdentity: "meta-a", OwnerIncarnation: "inc-1", Result: changed}); err == nil {
		t.Fatal("changed owner evidence was accepted")
	}
	if _, err := PrepareStartedRollbackOwnerProof(context.Background(), StartedRollbackOwnerProofConfig{Rollout: r, EvidencePath: filepath.Join(root, "owner-evidence.json"), AuthorityService: "meta", OwnerIdentity: "meta-b", OwnerIncarnation: "inc-1", Result: result}); err == nil {
		t.Fatal("mismatched owner identity was accepted")
	}
	if _, err := os.Stat(filepath.Join(root, "owner-evidence.json")); err != nil {
		t.Fatal(err)
	}
	ownerProofPath := filepath.Join(root, "owner-proof.json")
	if err := RetainStartedRollbackOwnerProof(context.Background(), ownerProofPath, proof); err != nil {
		t.Fatalf("retain owner proof: %v", err)
	}
	if err := RetainStartedRollbackOwnerProof(context.Background(), ownerProofPath, proof); err != nil {
		t.Fatalf("idempotent owner proof retention: %v", err)
	}
	retained, err := LoadMigrationStartedRollbackProof(ownerProofPath)
	if err != nil {
		t.Fatalf("load retained owner proof: %v", err)
	}
	retainedRaw, err := EncodeMigrationStartedRollbackProof(retained)
	if err != nil {
		t.Fatalf("encode retained owner proof: %v", err)
	}
	wantRaw, err := EncodeMigrationStartedRollbackProof(proof)
	if err != nil {
		t.Fatalf("encode expected owner proof: %v", err)
	}
	if !bytes.Equal(retainedRaw, wantRaw) {
		t.Fatalf("retained owner proof differs: got=%s want=%s", retainedRaw, wantRaw)
	}
	if err := os.WriteFile(ownerProofPath, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := RetainStartedRollbackOwnerProof(context.Background(), ownerProofPath, proof); err == nil {
		t.Fatal("drifted owner proof was replaced")
	}
	checkpointPath := filepath.Join(root, "started-rollback.checkpoint.json")
	if err := r.PersistStartedRollbackOwnerProofCheckpoint(context.Background(), checkpointPath, proof, result); err != nil {
		t.Fatalf("persist owner checkpoint: %v", err)
	}
	if err := r.PersistStartedRollbackOwnerProofCheckpoint(context.Background(), checkpointPath, proof, cm.MigrationAdminResult{}); err == nil {
		t.Fatal("owner_drained retry without a live Begin response was accepted")
	}
	checkpoint, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil {
		t.Fatalf("load owner checkpoint: %v", err)
	}
	if checkpoint.Stage != startedRollbackStageOwnerDrained || checkpoint.ProofKind != startedRollbackProofOwner {
		t.Fatalf("owner checkpoint=%+v", checkpoint)
	}
	if err := r.PersistStartedRollbackOwnerProofCheckpoint(context.Background(), checkpointPath, proof, result); err != nil {
		t.Fatalf("idempotent owner checkpoint retry: %v", err)
	}
	targetCompletion := startedRollbackTargetCompletion(t, "member-a", intent.TargetStateDigest, strings.Repeat("f", 64), intent.TargetStableStateDigest, time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC))
	targetProof, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, "target-a", strings.Repeat("3", 64), []MigrationStartedRollbackTargetCompletion{targetCompletion})
	if err != nil {
		t.Fatalf("build target proof: %v", err)
	}
	targetProofPath := filepath.Join(root, "target-proof.json")
	if err := RetainStartedRollbackProof(context.Background(), targetProofPath, targetProof); err != nil {
		t.Fatalf("retain target proof: %v", err)
	}
	badCompletion := targetCompletion
	badCompletion.Completion.TargetStateInventorySHA256 = strings.Repeat("b", 64)
	if err := r.AdvanceStartedRollbackRetainedTargetProofCheckpoint(context.Background(), checkpointPath, targetProofPath, "target-a", strings.Repeat("3", 64), []MigrationStartedRollbackTargetCompletion{badCompletion}, result); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("retained target proof accepted drifted inventory: %v", err)
	}
	unchangedCheckpoint, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || unchangedCheckpoint.Stage != startedRollbackStageOwnerDrained {
		t.Fatalf("drifted retained proof advanced checkpoint: checkpoint=%+v err=%v", unchangedCheckpoint, err)
	}
	if err := r.PersistStartedRollbackTargetProofCheckpoint(context.Background(), checkpointPath, targetProof, cm.MigrationAdminResult{}); err == nil {
		t.Fatal("owner_drained target checkpoint accepted an empty live Begin response")
	}
	if err := r.AdvanceStartedRollbackRetainedTargetProofCheckpoint(context.Background(), checkpointPath, targetProofPath, "target-a", strings.Repeat("3", 64), []MigrationStartedRollbackTargetCompletion{targetCompletion}, result); err != nil {
		t.Fatalf("resume retained target proof: %v", err)
	}
	targetCheckpoint, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || targetCheckpoint.Stage != startedRollbackStageTargetStopped {
		t.Fatalf("target checkpoint=%+v err=%v", targetCheckpoint, err)
	}
	if err := r.PersistStartedRollbackTargetProofCheckpoint(context.Background(), checkpointPath, targetProof, cm.MigrationAdminResult{}); err != nil {
		t.Fatalf("target checkpoint retry without live Begin response: %v", err)
	}
	wrongTarget := targetProof
	wrongTargetValue := *targetProof.Target
	wrongTargetValue.TargetIdentity = "target-b"
	wrongTarget.Target = &wrongTargetValue
	if err := r.PersistStartedRollbackTargetProofCheckpoint(context.Background(), checkpointPath, wrongTarget, cm.MigrationAdminResult{}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("target checkpoint retry accepted a different proof: %v", err)
	}
	if err := r.PersistStartedRollbackOwnerProofCheckpoint(context.Background(), checkpointPath, proof, result); err != nil {
		t.Fatalf("owner retry after target checkpoint: %v", err)
	}
	if err := r.PersistStartedRollbackOwnerProofCheckpoint(context.Background(), checkpointPath, proof, cm.MigrationAdminResult{}); err != nil {
		t.Fatalf("owner retry after target checkpoint without live Begin response: %v", err)
	}
	wrongService := proof
	wrongOwner := *proof.Owner
	wrongOwner.AuthorityService = "auth"
	wrongService.Owner = &wrongOwner
	if err := r.PersistStartedRollbackOwnerProofCheckpoint(context.Background(), checkpointPath, wrongService, cm.MigrationAdminResult{}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("owner retry after target checkpoint accepted a foreign service: %v", err)
	}
	if err := r.PersistStartedRollbackQuarantineCheckpoint(context.Background(), checkpointPath, targetProof, result, []string{"member-a"}); err != nil {
		t.Fatalf("persist quarantine checkpoint: %v", err)
	}
	quarantineCheckpoint, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || quarantineCheckpoint.Stage != startedRollbackStageQuarantine || len(quarantineCheckpoint.CompletedMemberIDs) != 1 || quarantineCheckpoint.CompletedMemberIDs[0] != "member-a" {
		t.Fatalf("quarantine checkpoint=%+v err=%v", quarantineCheckpoint, err)
	}
	if err := r.PersistStartedRollbackQuarantineCheckpoint(context.Background(), checkpointPath, targetProof, result, []string{"member-a"}); err != nil {
		t.Fatalf("idempotent quarantine checkpoint retry: %v", err)
	}
	endFence := fence
	endFence.OperationToken = ""
	endResult := cm.MigrationAdminResult{Fence: &endFence}
	if err := r.PersistStartedRollbackEndCheckpoint(context.Background(), checkpointPath, operation, endResult); err != nil {
		t.Fatalf("recover end checkpoint after token-absent Authority response: %v", err)
	}
	closedCheckpoint, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil || closedCheckpoint.Stage != startedRollbackStageClosed {
		t.Fatalf("closed checkpoint=%+v err=%v", closedCheckpoint, err)
	}
	endedState, exists, err := readMigrationRolloutState(statePath)
	if err != nil || !exists || endedState.StartedRollbackIntent == nil || !endedState.StartedRollbackIntent.HoldEnded {
		t.Fatalf("token-absent Authority response did not persist ended hold: exists=%t err=%v", exists, err)
	}
	if err := r.PersistStartedRollbackEndCheckpoint(context.Background(), checkpointPath, operation, endResult); err != nil {
		t.Fatalf("idempotent end checkpoint retry: %v", err)
	}
	if err := r.PersistStartedRollbackEndCheckpoint(context.Background(), checkpointPath, cm.MigrationOperation{}, cm.MigrationAdminResult{}); err != nil {
		t.Fatalf("closed checkpoint must be idempotent without a live End result: %v", err)
	}
	emptyClosed := closedCheckpoint
	emptyClosed.CompletedMemberIDs = nil
	if err := writeMigrationStartedRollbackCheckpoint(checkpointPath, emptyClosed); err != nil {
		t.Fatalf("write empty-member closed checkpoint: %v", err)
	}
	if err := r.PersistStartedRollbackEndCheckpoint(context.Background(), checkpointPath, cm.MigrationOperation{}, cm.MigrationAdminResult{}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("closed checkpoint accepted an empty completed member set: %v", err)
	}
	if err := writeMigrationStartedRollbackCheckpoint(checkpointPath, closedCheckpoint); err != nil {
		t.Fatalf("restore closed checkpoint: %v", err)
	}
	driftedState, exists, err := readMigrationRolloutState(statePath)
	if err != nil || !exists || driftedState.StartedRollbackIntent == nil {
		t.Fatalf("reload closed rollout state: exists=%t err=%v", exists, err)
	}
	driftedIntent := *driftedState.StartedRollbackIntent
	driftedIntent.OperationToken = strings.Repeat("9", 64)
	driftedState.StartedRollbackIntent = &driftedIntent
	if err := writeMigrationRolloutState(statePath, driftedState); err != nil {
		t.Fatalf("write drifted rollout state: %v", err)
	}
	if err := r.PersistStartedRollbackEndCheckpoint(context.Background(), checkpointPath, cm.MigrationOperation{}, cm.MigrationAdminResult{}); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("closed checkpoint accepted mismatched rollout state: %v", err)
	}
}
