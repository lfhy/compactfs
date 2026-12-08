package clusterruntime

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestCanonicalMigrationOwnerEvidenceSortsStructFieldOrder(t *testing.T) {
	// The Meta/Auth proof services marshal Go structs, so field order follows
	// declaration order instead of the canonical key order that owner-proof
	// retention hashes.
	raw := json.RawMessage(`{"version":1,"cluster_id":"c","node_id":"meta-a","namespaces":[{"namespace_id":"root","mutation_ops":0}]}`)
	got, err := canonicalMigrationOwnerEvidence(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"cluster_id":"c","namespaces":[{"mutation_ops":0,"namespace_id":"root"}],"node_id":"meta-a","version":1}`
	if string(got) != want {
		t.Fatalf("canonical evidence=%s want=%s", got, want)
	}
	if !isValidMigrationEvidence(got) {
		t.Fatalf("canonical evidence is rejected by retention validation: %s", got)
	}
	// Numbers must keep their literal form rather than being rewritten as
	// floating point.
	big, err := canonicalMigrationOwnerEvidence(json.RawMessage(`{"last":9007199254740993}`))
	if err != nil || string(big) != `{"last":9007199254740993}` {
		t.Fatalf("large number canonical evidence=%s err=%v", big, err)
	}
}

func TestCanonicalMigrationOwnerEvidenceRejectsInvalidInput(t *testing.T) {
	for _, raw := range []json.RawMessage{
		nil,
		json.RawMessage(`null`),
		json.RawMessage(`[]`),
		json.RawMessage(`{"a":1,"a":2}`),
		json.RawMessage(`{"a":`),
	} {
		if _, err := canonicalMigrationOwnerEvidence(raw); !errors.Is(err, ErrMigrationRolloutProof) {
			t.Fatalf("evidence %q err=%v", raw, err)
		}
	}
}
