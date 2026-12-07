package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

// PersistStartedRollbackTargetProofCheckpoint records the target-stopped
// stage after a live target proof has been validated. The owner-drained
// checkpoint must already exist; this helper never creates an owner proof,
// calls quarantine, or ends the Authority operation. A retry at target_stopped
// or a later stage accepts only the same canonical proof digest.
func (r *MigrationRollout) PersistStartedRollbackTargetProofCheckpoint(ctx context.Context, path string, proof MigrationStartedRollbackProof, result cm.MigrationAdminResult) error {
	if ctx == nil {
		return fmt.Errorf("%w: target checkpoint context is nil", ErrMigrationRolloutState)
	}
	digest, err := r.ValidateStartedRollbackProofResult(ctx, proof, result)
	if err != nil {
		return err
	}
	if proof.Kind != startedRollbackProofTarget || proof.Target == nil {
		return fmt.Errorf("%w: target checkpoint requires a target proof", ErrMigrationRolloutProof)
	}
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	state, exists, readErr := readMigrationRolloutState(r.cfg.StatePath)
	release()
	if readErr != nil {
		return readErr
	}
	if !exists || state.StartedRollbackIntent == nil {
		return fmt.Errorf("%w: target checkpoint requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	checkpoint, loadErr := LoadMigrationStartedRollbackCheckpoint(path)
	if loadErr != nil {
		if !errors.Is(loadErr, os.ErrNotExist) {
			return loadErr
		}
		return fmt.Errorf("%w: target checkpoint requires an owner_drained checkpoint", ErrMigrationRolloutState)
	}
	if err := validateStartedRollbackCheckpointBinding(state, checkpoint); err != nil {
		return err
	}
	stage := startedRollbackCheckpointStageIndex(checkpoint.Stage)
	if stage >= startedRollbackCheckpointStageIndex(startedRollbackStageTargetStopped) {
		if checkpoint.ProofKind != startedRollbackProofTarget || checkpoint.ProofSHA256 != digest {
			return fmt.Errorf("%w: retained target checkpoint proof differs", ErrMigrationRolloutProof)
		}
		return nil
	}
	if stage != startedRollbackCheckpointStageIndex(startedRollbackStageOwnerDrained) {
		return fmt.Errorf("%w: target checkpoint requires owner_drained stage", ErrMigrationRolloutState)
	}
	target := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageTargetStopped, startedRollbackProofTarget, digest)
	return r.AdvanceStartedRollbackCheckpointResult(ctx, path, target, result)
}
