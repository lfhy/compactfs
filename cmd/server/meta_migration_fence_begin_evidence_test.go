package server

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestMetaMigrationFenceBeginRouteRetainsBarrierEvidence binds the real Meta
// migration-admin handler to a generation registry and checks that the
// callback-scoped owner evidence sampled inside the held barrier survives the
// fence+begin route and a JSON round trip of the diagnostic result.
func TestMetaMigrationFenceBeginRouteRetainsBarrierEvidence(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	template := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
	}
	installed := template
	installed.Source = cm.MigrationCut{
		Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1,
		ClusterID: "meta-route", NodeID: "meta-a", Incarnation: "generation-a",
		Epoch: 1, Last: 4, Committed: 4, Applied: 4, HeadHash: strings.Repeat("a", 32),
	}
	installed.OperationToken = strings.Repeat("4", 64)
	digest, err := cm.MigrationFenceSHA256(installed)
	if err != nil {
		t.Fatal(err)
	}
	operation := cm.MigrationOperation{MigrationID: installed.MigrationID, Token: installed.OperationToken, FenceSHA256: digest}
	// The generation proof is marshaled from a Go struct; the registry
	// canonicalizes it at capture so retention hashes a stable encoding.
	evidence := json.RawMessage(`{"namespaces":[{"mutation_ops":0,"namespace_id":"root"}],"node_id":"meta-a","version":1}`)
	registry, err := clusterruntime.NewMigrationOwnerDrainRegistry(clusterruntime.MigrationOwnerDrainRegistryConfig{
		Parent: parent,
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			t.Fatal("plain Begin must not run for a fence template")
			return cm.MigrationAdminResult{}, nil
		},
		BeginFence: func(_ context.Context, _, _ string, _ cm.MigrationFence, gotEvidence json.RawMessage) (cm.MigrationAdminResult, error) {
			if string(gotEvidence) != string(evidence) {
				t.Fatalf("fence begin evidence=%s want=%s", gotEvidence, evidence)
			}
			fences, operations := installed, operation
			return cm.MigrationAdminResult{Fence: &fences, Operation: &operations,
				Quiesced: true, ProofVersion: cm.MigrationProofVersion, QuiesceEvidence: gotEvidence}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			ended := installed
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	held := false
	if err := registry.Activate(context.Background(), "meta-generation-a", clusterruntime.MigrationOwnerDrainGenerationConfig{
		Quiesce: func(_ context.Context, callback func() error) error {
			held = true
			defer func() { held = false }()
			return callback()
		},
		Proof: func(context.Context) (json.RawMessage, error) {
			if !held {
				return nil, clusterruntime.ErrMigrationRolloutProof
			}
			return evidence, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	handler := newMetaMigrationAdminHandlerWithOwnerDrain(nil, nil, func() *clusterruntime.MigrationOwnerDrainRegistry { return registry })
	request, err := json.Marshal(cm.MigrationFenceBeginRequest{
		MigrationID: template.MigrationID, AuthorityMigrationID: template.AuthorityMigrationID,
		NativeMigrationID: template.NativeMigrationID, Destination: template.Destination,
		Token: installed.OperationToken,
	})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationFenceBegin, request)
	if err != nil {
		t.Fatalf("fence begin route: %v", err)
	}
	result, ok := value.(cm.MigrationAdminResult)
	if !ok {
		t.Fatalf("fence begin route result type %T", value)
	}
	if !result.Quiesced || result.ProofVersion != cm.MigrationProofVersion || string(result.QuiesceEvidence) != string(evidence) {
		t.Fatalf("fence begin route dropped barrier evidence: %+v", result)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var roundTrip cm.MigrationAdminResult
	if err := json.Unmarshal(raw, &roundTrip); err != nil {
		t.Fatal(err)
	}
	if string(roundTrip.QuiesceEvidence) != string(evidence) {
		t.Fatalf("JSON round trip dropped barrier evidence: %+v", roundTrip)
	}
	if err := cm.ValidateMigrationOperationBeginResult(roundTrip, operation); err != nil {
		t.Fatalf("round-trip fence begin result no longer validates: %v", err)
	}
}
