package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

// PersistStartedRollbackEndCheckpoint consumes an authenticated End or
// token-absent EndStatus result after quarantine is complete, records
// hold_ended, and then closes the checkpoint. It never accepts an active
// token or an incomplete quarantine member set.
func (r *MigrationRollout) PersistStartedRollbackEndCheckpoint(ctx context.Context, path string, operation cm.MigrationOperation, result cm.MigrationAdminResult) error {
	if ctx == nil {
		return fmt.Errorf("%w: end checkpoint context is nil", ErrMigrationRolloutState)
	}
	if err := r.ObserveStartedRollbackOperationResult(ctx, operation, result); err != nil {
		return err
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
		return fmt.Errorf("%w: end checkpoint requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	checkpoint, loadErr := LoadMigrationStartedRollbackCheckpoint(path)
	if loadErr != nil {
		if !errors.Is(loadErr, os.ErrNotExist) {
			return loadErr
		}
		return fmt.Errorf("%w: end checkpoint is missing", ErrMigrationRolloutState)
	}
	if err := validateStartedRollbackCheckpointBinding(state, checkpoint); err != nil {
		return err
	}
	if checkpoint.Stage == startedRollbackStageClosed {
		return nil
	}
	if checkpoint.Stage != startedRollbackStageQuarantine && checkpoint.Stage != startedRollbackStageHoldEnded {
		return fmt.Errorf("%w: end checkpoint requires quarantine_partial or hold_ended stage", ErrMigrationRolloutState)
	}
	if len(checkpoint.CompletedMemberIDs) == 0 {
		return fmt.Errorf("%w: end checkpoint has no completed quarantine members", ErrMigrationRolloutProof)
	}
	if checkpoint.Stage == startedRollbackStageQuarantine {
		intent := *state.StartedRollbackIntent
		holdEnded := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageHoldEnded, checkpoint.ProofKind, checkpoint.ProofSHA256, checkpoint.CompletedMemberIDs...)
		if err := r.AdvanceStartedRollbackCheckpointEndResult(ctx, path, holdEnded, operation, result); err != nil {
			return err
		}
		checkpoint = holdEnded
	}
	closed := checkpoint
	closed.Stage = startedRollbackStageClosed
	return r.AdvanceStartedRollbackCheckpointEndResult(ctx, path, closed, operation, result)
}
