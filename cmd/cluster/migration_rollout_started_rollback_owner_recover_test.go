package clusterruntime

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestRecoverStartedRollbackOwnerProofValidatesRetainedArtifacts(t *testing.T) {
	root := t.TempDir()
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1},
		Source:      cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: "owner-recovery", NodeID: "meta-a", Incarnation: "inc-1", Epoch: 1, Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("d", 32)},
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
	evidencePath := filepath.Join(root, "owner-evidence.json")
	proofPath := filepath.Join(root, "owner-proof.json")
	checkpointPath := filepath.Join(root, "checkpoint.json")
	result := cm.MigrationAdminResult{Fence: &fence, Operation: &operation, Quiesced: true, ProofVersion: cm.MigrationProofVersion, QuiesceEvidence: json.RawMessage(`{"incarnation":"inc-1","sequence":7}`)}
	proof, err := PrepareStartedRollbackOwnerProof(context.Background(), StartedRollbackOwnerProofConfig{Rollout: r, EvidencePath: evidencePath, AuthorityService: "meta", OwnerIdentity: "meta-a", OwnerIncarnation: "inc-1", Result: result})
	if err != nil {
		t.Fatal(err)
	}
	if err := RetainStartedRollbackOwnerProof(context.Background(), proofPath, proof); err != nil {
		t.Fatal(err)
	}
	if err := r.PersistStartedRollbackOwnerProofCheckpoint(context.Background(), checkpointPath, proof, result); err != nil {
		t.Fatalf("persist owner checkpoint: %v", err)
	}
	recovered, ok, err := r.RecoverStartedRollbackOwnerProof(context.Background(), proofPath, evidencePath, checkpointPath)
	if err != nil || !ok {
		t.Fatalf("recover retained owner proof: ok=%t err=%v", ok, err)
	}
	if recovered.OperationToken != token || recovered.Owner == nil {
		t.Fatalf("recovered proof drift: %+v", recovered)
	}
	otherEvidencePath := filepath.Join(root, "other-evidence.json")
	if err := os.WriteFile(otherEvidencePath, []byte(`{"incarnation":"inc-1","sequence":8}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.RecoverStartedRollbackOwnerProof(context.Background(), proofPath, otherEvidencePath, checkpointPath); err == nil {
		t.Fatal("recovery accepted changed owner evidence")
	}
	targetCheckpoint := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageTargetStopped, startedRollbackProofTarget, strings.Repeat("f", 64))
	if err := writeMigrationStartedRollbackCheckpoint(checkpointPath, targetCheckpoint); err != nil {
		t.Fatal(err)
	}
	recovered, ok, err = r.RecoverStartedRollbackOwnerProof(context.Background(), proofPath, evidencePath, checkpointPath)
	if err != nil || !ok {
		t.Fatalf("target-stopped checkpoint was not treated as terminal: ok=%t err=%v", ok, err)
	}
	if recovered.OperationToken != token || recovered.Owner == nil {
		t.Fatalf("terminal recovery proof drift: %+v", recovered)
	}
	if err := os.Remove(proofPath); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := r.RecoverStartedRollbackOwnerProof(context.Background(), proofPath, evidencePath, checkpointPath); err != nil || ok {
		t.Fatalf("missing proof recovery ok=%t err=%v", ok, err)
	}
}
