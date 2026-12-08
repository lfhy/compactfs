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
// or a later stage accepts only the same canonical proof digest and does not
// require a live Authority Begin response. The helper never ends the operation.
func (r *MigrationRollout) PersistStartedRollbackTargetProofCheckpoint(ctx context.Context, path string, proof MigrationStartedRollbackProof, result cm.MigrationAdminResult) error {
	if ctx == nil {
		return fmt.Errorf("%w: target checkpoint context is nil", ErrMigrationRolloutState)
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
	if err := validateStartedRollbackProofIntentBinding(state, intent, proof); err != nil {
		return err
	}
	digest, err := MigrationStartedRollbackProofSHA256(proof)
	if err != nil {
		return err
	}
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
	liveDigest, err := r.ValidateStartedRollbackProofResult(ctx, proof, result)
	if err != nil {
		return err
	}
	if liveDigest != digest {
		return fmt.Errorf("%w: live target proof digest differs from canonical proof", ErrMigrationRolloutProof)
	}
	target := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageTargetStopped, startedRollbackProofTarget, digest)
	return r.AdvanceStartedRollbackCheckpointResult(ctx, path, target, result)
}

// AdvanceStartedRollbackRetainedTargetProofCheckpoint consumes a target proof
// retained before the target_stopped checkpoint write. It rebuilds the exact
// proof from the caller's current completion evidence, requires every
// completion inventory digest to match the durable intent, and only then
// advances the checkpoint. No target stop or wait action is performed.
func (r *MigrationRollout) AdvanceStartedRollbackRetainedTargetProofCheckpoint(ctx context.Context, checkpointPath, retainedProofPath, targetIdentity, preStopFrontierSHA256 string, completions []MigrationStartedRollbackTargetCompletion, result cm.MigrationAdminResult) error {
	if ctx == nil {
		return fmt.Errorf("%w: retained target checkpoint context is nil", ErrMigrationRolloutState)
	}
	proof, err := LoadMigrationStartedRollbackProof(retainedProofPath)
	if err != nil {
		return fmt.Errorf("%w: load retained target proof: %v", ErrMigrationRolloutProof, err)
	}
	if proof.Kind != startedRollbackProofTarget || proof.Target == nil {
		return fmt.Errorf("%w: retained target checkpoint requires a target proof", ErrMigrationRolloutProof)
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
		return fmt.Errorf("%w: retained target checkpoint requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	if len(completions) == 0 {
		return fmt.Errorf("%w: retained target proof has no completion evidence", ErrMigrationRolloutProof)
	}
	// The retained proof is rebuilt from the same bound completions and must
	// hash to the retained digest. The observed post-stop inventory is not
	// compared with intent.TargetStateDigest: that digest is the rollback
	// restore baseline, while a graceful Raft stop legitimately rewrites
	// term/vote/log bytes after the last served write.
	expected, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, targetIdentity, preStopFrontierSHA256, completions)
	if err != nil {
		return fmt.Errorf("%w: rebuild retained target proof: %v", ErrMigrationRolloutProof, err)
	}
	expectedDigest, err := MigrationStartedRollbackProofSHA256(expected)
	if err != nil {
		return err
	}
	retainedDigest, err := r.ValidateStartedRollbackProofResult(ctx, proof, result)
	if err != nil {
		return err
	}
	if retainedDigest != expectedDigest {
		return fmt.Errorf("%w: retained target proof differs from completion evidence", ErrMigrationRolloutProof)
	}
	return r.PersistStartedRollbackTargetProofCheckpoint(ctx, checkpointPath, proof, result)
}
