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
	state, checkpoint, err := r.loadStartedRollbackEndCheckpoint(path)
	if err != nil {
		return err
	}
	if checkpoint.Stage == startedRollbackStageClosed {
		if len(checkpoint.CompletedMemberIDs) == 0 {
			return fmt.Errorf("%w: closed end checkpoint has no completed quarantine members", ErrMigrationRolloutProof)
		}
		return nil
	}
	if err := r.ObserveStartedRollbackOperationResult(ctx, operation, result); err != nil {
		return err
	}
	state, checkpoint, err = r.loadStartedRollbackEndCheckpoint(path)
	if err != nil {
		return err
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

// loadStartedRollbackEndCheckpoint validates the local durable prerequisites
// before any Authority observation. In particular, a closed checkpoint is
// terminal and must remain idempotent after the service or credentials have
// been retired.
func (r *MigrationRollout) loadStartedRollbackEndCheckpoint(path string) (migrationRolloutState, MigrationStartedRollbackCheckpoint, error) {
	var state migrationRolloutState
	if err := r.validateManagedPaths(); err != nil {
		return state, MigrationStartedRollbackCheckpoint{}, err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return state, MigrationStartedRollbackCheckpoint{}, err
	}
	state, exists, readErr := readMigrationRolloutState(r.cfg.StatePath)
	release()
	if readErr != nil {
		return state, MigrationStartedRollbackCheckpoint{}, readErr
	}
	if !exists || state.StartedRollbackIntent == nil {
		return state, MigrationStartedRollbackCheckpoint{}, fmt.Errorf("%w: end checkpoint requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	checkpoint, loadErr := LoadMigrationStartedRollbackCheckpoint(path)
	if loadErr != nil {
		if !errors.Is(loadErr, os.ErrNotExist) {
			return state, MigrationStartedRollbackCheckpoint{}, loadErr
		}
		return state, MigrationStartedRollbackCheckpoint{}, fmt.Errorf("%w: end checkpoint is missing", ErrMigrationRolloutState)
	}
	if err := validateStartedRollbackCheckpointBinding(state, checkpoint); err != nil {
		return state, MigrationStartedRollbackCheckpoint{}, err
	}
	return state, checkpoint, nil
}
