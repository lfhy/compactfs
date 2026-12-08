package clusterruntime

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// canonicalMigrationOwnerEvidence normalizes callback-scoped owner evidence to
// the canonical JSON encoding that owner-proof retention requires. The owner
// services marshal Go structs, whose field order follows declaration order, so
// structurally identical proofs are not guaranteed to be canonical JSON.
// Retention hashes and compares the exact bytes, so canonicalization happens
// once at capture: object keys are sorted recursively, numbers keep their
// literal form, and duplicate keys are rejected instead of being silently
// collapsed.
func canonicalMigrationOwnerEvidence(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || !json.Valid(trimmed) {
		return nil, fmt.Errorf("%w: owner drain proof callback returned invalid evidence", ErrMigrationRolloutProof)
	}
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return nil, fmt.Errorf("%w: owner drain proof callback returned non-object evidence", ErrMigrationRolloutProof)
	}
	if int64(len(trimmed)) > migrationRolloutMaxBytes {
		return nil, fmt.Errorf("%w: owner drain proof callback returned oversized evidence", ErrMigrationRolloutProof)
	}
	if err := rejectDuplicateNativeJSONKeys(trimmed); err != nil {
		return nil, fmt.Errorf("%w: owner drain proof callback evidence: %v", ErrMigrationRolloutProof, err)
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("%w: decode owner drain proof evidence: %v", ErrMigrationRolloutProof, err)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("%w: canonicalize owner drain proof evidence: %v", ErrMigrationRolloutProof, err)
	}
	if !isValidMigrationEvidence(canonical) {
		return nil, fmt.Errorf("%w: canonical owner drain proof evidence is not bounded canonical JSON", ErrMigrationRolloutProof)
	}
	return canonical, nil
}
