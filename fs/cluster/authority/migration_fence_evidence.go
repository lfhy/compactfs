package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

const (
	// MigrationFenceEvidenceMaxBytes bounds the owner-barrier proof that may be
	// stored in the same consensus entry as a migration fence and its hold. The
	// bound is independent of any lease or timeout: it only keeps one replicated
	// command (and every snapshot that retains it) finite.
	MigrationFenceEvidenceMaxBytes = 64 << 10
)

// ErrMigrationEvidenceUnavailable reports that an exact held operation has no
// durable owner evidence. Callers must not substitute status, a TTL or a fresh
// out-of-barrier sample for the proof that was captured at drain time.
var ErrMigrationEvidenceUnavailable = errors.New("migration owner evidence is unavailable")

// ValidateMigrationFenceEvidence checks the canonical, bounded owner proof
// shape accepted with an atomic fence install+hold. Assemblers normalize the
// owner callback bytes before the barrier closes; Authority independently
// rejects whitespace, unsorted keys, duplicate keys, non-objects, null and
// oversized input.
func ValidateMigrationFenceEvidence(raw json.RawMessage) error {
	return validateMigrationFenceEvidence(raw)
}

func validateMigrationFenceEvidence(raw json.RawMessage) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || !json.Valid(trimmed) {
		return fmt.Errorf("%w: owner evidence must be nonempty valid JSON", ErrMigrationMismatch)
	}
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return fmt.Errorf("%w: owner evidence must be a JSON object", ErrMigrationMismatch)
	}
	if len(trimmed) > MigrationFenceEvidenceMaxBytes {
		return fmt.Errorf("%w: owner evidence exceeds %d bytes", ErrMigrationMismatch, MigrationFenceEvidenceMaxBytes)
	}
	if err := rejectDuplicateJSONKeys(trimmed); err != nil {
		return fmt.Errorf("%w: owner evidence has duplicate keys: %v", ErrMigrationMismatch, err)
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return fmt.Errorf("%w: decode owner evidence: %v", ErrMigrationMismatch, err)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("%w: canonicalize owner evidence: %v", ErrMigrationMismatch, err)
	}
	if !bytes.Equal(canonical, trimmed) {
		return fmt.Errorf("%w: owner evidence is not canonical JSON", ErrMigrationMismatch)
	}
	return nil
}
