package clusterruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	if _, err := os.Stat(filepath.Join(root, "owner-evidence.json")); err != nil {
		t.Fatal(err)
	}
}
