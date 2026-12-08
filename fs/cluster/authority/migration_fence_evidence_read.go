package authority

import (
	"encoding/json"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// MigrationOperationForFence returns the immutable operation bound to the
// fence's current token. It fails closed when the fence carries no token.
func MigrationOperationForFence(fence MigrationFence) (MigrationOperation, error) {
	return migrationOperationForFence(fence)
}

// MigrationOperationEvidence returns the canonical owner evidence that was
// committed in the same consensus entry as the exact held fence and token. It
// is a durable-state read, not a new owner proof: the evidence was sampled
// inside the original drain barrier and its identity is bound to the immutable
// fence digest. Reading it on a lagging follower is safe because the entry is
// atomic and immutable; an absent entry fails closed instead of inferring a
// proof from status or a later out-of-barrier sample.
func (a *Authority) MigrationOperationEvidence(operation MigrationOperation) (json.RawMessage, error) {
	if !migrationIDPattern.MatchString(operation.MigrationID) {
		return nil, fmt.Errorf("%w: invalid migration id", ErrMigrationMismatch)
	}
	if err := validateMigrationOperationToken(operation.Token); err != nil {
		return nil, err
	}
	fence, ok := a.migrationFenceSnapshot()
	if !ok || fence.MigrationID != operation.MigrationID || fence.OperationToken != operation.Token {
		return nil, ErrMigrationOperationNotFound
	}
	if err := validateMigrationOperationFenceDigest(fence, operation); err != nil {
		return nil, err
	}
	evidence, err := a.durableMigrationEvidence(fence, operation.Token)
	if err != nil {
		return nil, err
	}
	if len(evidence) == 0 {
		return nil, ErrMigrationEvidenceUnavailable
	}
	return evidence, nil
}

// MigrationFencedOperation is the recovery read used by a serving generation
// that has already retired itself through the fence: it returns the exact
// durable fence, operation and owner evidence for a caller-supplied migration
// ID and token. It never manufactures evidence for a token-only hold.
func (a *Authority) MigrationFencedOperation(migrationID, token string) (MigrationFence, MigrationOperation, json.RawMessage, error) {
	var zeroFence MigrationFence
	var zeroOperation MigrationOperation
	if !migrationIDPattern.MatchString(migrationID) {
		return zeroFence, zeroOperation, nil, fmt.Errorf("%w: invalid migration id", ErrMigrationMismatch)
	}
	if err := validateMigrationOperationToken(token); err != nil {
		return zeroFence, zeroOperation, nil, err
	}
	fence, ok := a.migrationFenceSnapshot()
	if !ok || fence.MigrationID != migrationID {
		return zeroFence, zeroOperation, nil, ErrMigrationOperationNotFound
	}
	if fence.OperationToken != token {
		if fence.OperationToken == "" {
			return zeroFence, zeroOperation, nil, ErrMigrationOperationNotFound
		}
		return zeroFence, zeroOperation, nil, ErrMigrationOperationHeld
	}
	operation, err := migrationOperationForFence(fence)
	if err != nil {
		return zeroFence, zeroOperation, nil, err
	}
	evidence, err := a.MigrationOperationEvidence(operation)
	if err != nil {
		return zeroFence, zeroOperation, nil, err
	}
	return fence, operation, evidence, nil
}

func (a *Authority) durableMigrationEvidence(fence MigrationFence, token string) (json.RawMessage, error) {
	operation, err := migrationOperationForFence(fence)
	if err != nil {
		return nil, err
	}
	if operation.Token != token {
		return nil, ErrMigrationOperationHeld
	}
	var record migrationFenceControlRecord
	err = a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(migrationControlBucket)
		if bucket == nil || len(bucket.Get(migrationControlKey)) == 0 {
			return errors.New("migration control marker is missing")
		}
		return decodeDurableMigrationFenceControl(bucket.Get(migrationControlKey), &record)
	})
	if err != nil {
		return nil, err
	}
	fenceDigest, err := migrationFenceDigest(fence)
	if err != nil {
		return nil, err
	}
	if record.Operation != migrationFenceCommandInstall || record.MigrationID != fence.MigrationID ||
		record.FenceSHA256 != fenceDigest || operation.FenceSHA256 == "" {
		return nil, fmt.Errorf("%w: durable migration control marker differs from the held operation", ErrMigrationMismatch)
	}
	return append(json.RawMessage(nil), record.Evidence...), nil
}
