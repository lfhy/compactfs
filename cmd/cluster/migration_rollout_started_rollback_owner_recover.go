package clusterruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
)

// RecoverStartedRollbackOwnerProof validates an already retained owner proof,
// its callback evidence and checkpoint against the durable started-rollback
// intent without opening a live owner barrier. It is the idempotent path for a
// fenced target whose serving generation has already retired: the evidence was
// captured in the begin barrier and retained by the prepare step, so replaying
// the owner-proof action must validate it rather than require a second drain.
//
// A missing proof means "not recovered" (ok=false) and leaves the caller to
// take the live path. A present proof with missing, older or mismatched
// evidence/checkpoint fails closed.
func (r *MigrationRollout) RecoverStartedRollbackOwnerProof(ctx context.Context, proofPath, evidencePath, checkpointPath string) (MigrationStartedRollbackProof, bool, error) {
	var zero MigrationStartedRollbackProof
	if ctx == nil {
		return zero, false, fmt.Errorf("%w: owner proof recovery context is nil", ErrMigrationRolloutState)
	}
	if r == nil {
		return zero, false, fmt.Errorf("%w: owner proof recovery rollout is nil", ErrMigrationRolloutState)
	}
	if err := r.validateManagedPaths(); err != nil {
		return zero, false, err
	}
	if err := validateMigrationRolloutPath("started rollback owner proof", proofPath); err != nil {
		return zero, false, err
	}
	if err := validateMigrationRolloutPath("started rollback owner evidence", evidencePath); err != nil {
		return zero, false, err
	}
	if _, statErr := os.Lstat(proofPath); errors.Is(statErr, os.ErrNotExist) {
		return zero, false, nil
	} else if statErr != nil {
		return zero, false, statErr
	}
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return zero, false, err
	}
	if err := r.validateStateConfig(state); err != nil {
		return zero, false, err
	}
	if state.StartedRollbackIntent == nil || !state.StartedRollbackIntent.HoldStarted {
		return zero, false, fmt.Errorf("%w: retained owner proof exists without a bound started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	checkpoint, err := LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil {
		return zero, false, err
	}
	if err := validateStartedRollbackCheckpointBinding(state, checkpoint); err != nil {
		return zero, false, err
	}
	stageIndex := startedRollbackCheckpointStageIndex(checkpoint.Stage)
	if stageIndex < startedRollbackCheckpointStageIndex(startedRollbackStageOwnerDrained) {
		return zero, false, fmt.Errorf("%w: retained owner proof checkpoint is still %q", ErrMigrationRolloutState, checkpoint.Stage)
	}
	proof, err := LoadMigrationStartedRollbackProof(proofPath)
	if err != nil {
		return zero, false, err
	}
	if proof.Kind != startedRollbackProofOwner || proof.Owner == nil {
		return zero, false, fmt.Errorf("%w: retained proof is not an owner proof", ErrMigrationRolloutProof)
	}
	if stageIndex == startedRollbackCheckpointStageIndex(startedRollbackStageOwnerDrained) {
		if checkpoint.ProofKind != startedRollbackProofOwner {
			return zero, false, fmt.Errorf("%w: checkpoint proof kind %q is not owner drain", ErrMigrationRolloutProof, checkpoint.ProofKind)
		}
		digest, err := MigrationStartedRollbackProofSHA256(proof)
		if err != nil {
			return zero, false, err
		}
		if digest != checkpoint.ProofSHA256 {
			return zero, false, fmt.Errorf("%w: retained owner proof digest differs from checkpoint", ErrMigrationRolloutProof)
		}
	}
	if proof.MigrationID != intent.MigrationID || proof.AuthorityMigrationID != intent.AuthorityMigrationID ||
		proof.NativeMigrationID != intent.NativeMigrationID || proof.Destination != intent.Destination ||
		proof.OperationToken != intent.OperationToken || proof.SourceFenceSHA256 != intent.SourceFenceSHA256 ||
		proof.OperationFenceSHA256 != intent.OperationFenceSHA256 {
		return zero, false, fmt.Errorf("%w: retained owner proof differs from started rollback intent", ErrMigrationRolloutProof)
	}
	evidence, err := os.ReadFile(evidencePath)
	if err != nil {
		return zero, false, fmt.Errorf("%w: read retained owner evidence: %v", ErrMigrationRolloutProof, err)
	}
	trimmed := bytes.TrimSpace(evidence)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || int64(len(trimmed)) > migrationRolloutMaxBytes || !isValidMigrationEvidence(trimmed) {
		return zero, false, fmt.Errorf("%w: retained owner evidence is not bounded canonical evidence", ErrMigrationRolloutProof)
	}
	sum := sha256.Sum256(trimmed)
	if hex.EncodeToString(sum[:]) != proof.Owner.QuiesceEvidenceSHA256 {
		return zero, false, fmt.Errorf("%w: retained owner evidence digest differs from owner proof", ErrMigrationRolloutProof)
	}
	if err := validateMigrationStartedRollbackProofShape(proof); err != nil {
		return zero, false, err
	}
	return proof, true, nil
}
