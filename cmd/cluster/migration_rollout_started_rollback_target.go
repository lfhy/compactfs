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

// PersistStartedRollbackTargetProofCheckpointOffline advances an
// owner_drained checkpoint after a coordinator crash stopped every target but
// happened before the target proof or checkpoint was published. The source
// Authority writer is therefore closed; the proof is bound to the exact
// durable fence by the offline reader rather than a live Begin response. The
// caller must have independently loaded every target-owned completion and
// reconstructed the proof from the durable intent before invoking this
// method. This is recovery from the stopped-target crash window, not a way to
// skip a live target stop while an Authority writer is active.
func (r *MigrationRollout) PersistStartedRollbackTargetProofCheckpointOffline(ctx context.Context, path string, proof MigrationStartedRollbackProof) error {
	if ctx == nil {
		return fmt.Errorf("%w: offline target checkpoint context is nil", ErrMigrationRolloutState)
	}
	if proof.Kind != startedRollbackProofTarget || proof.Target == nil {
		return fmt.Errorf("%w: offline target checkpoint requires a target proof", ErrMigrationRolloutProof)
	}
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	digest, err := r.ValidateStartedRollbackProof(ctx, proof)
	if err != nil {
		return fmt.Errorf("%w: validate offline target proof: %v", ErrMigrationRolloutProof, err)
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
		return fmt.Errorf("%w: offline target checkpoint requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	checkpoint, loadErr := LoadMigrationStartedRollbackCheckpoint(path)
	if loadErr != nil {
		if !errors.Is(loadErr, os.ErrNotExist) {
			return loadErr
		}
		return fmt.Errorf("%w: offline target checkpoint requires an owner_drained checkpoint", ErrMigrationRolloutState)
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
		return fmt.Errorf("%w: offline target checkpoint requires owner_drained stage", ErrMigrationRolloutState)
	}
	target := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageTargetStopped, startedRollbackProofTarget, digest)
	return r.AdvanceStartedRollbackCheckpoint(ctx, path, target)
}

// PersistStartedRollbackTargetProofCheckpointFromFence is the stopped
// HashiCorp-target counterpart of the offline checkpoint writer. A started
// rollback of an already-started HashiCorp target must validate the fence that
// was replicated to the stopped target Authority roots; the weighted source
// directory intentionally does not carry the target's live operation token.
// The caller must read and compare that exact fence from every stopped target
// root before reaching this method. The target writer must already be closed,
// so no live Begin can be observed.
func (r *MigrationRollout) PersistStartedRollbackTargetProofCheckpointFromFence(ctx context.Context, path string, proof MigrationStartedRollbackProof, fence cm.MigrationFence) error {
	if ctx == nil {
		return fmt.Errorf("%w: stopped-target checkpoint context is nil", ErrMigrationRolloutState)
	}
	if proof.Kind != startedRollbackProofTarget || proof.Target == nil {
		return fmt.Errorf("%w: stopped-target checkpoint requires a target proof", ErrMigrationRolloutProof)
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
		return fmt.Errorf("%w: stopped-target checkpoint requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	digest, err := validateStartedRollbackProofAgainstFence(state, intent, proof, fence)
	if err != nil {
		return fmt.Errorf("%w: validate stopped-target proof: %v", ErrMigrationRolloutProof, err)
	}
	checkpoint, loadErr := LoadMigrationStartedRollbackCheckpoint(path)
	if loadErr != nil {
		if !errors.Is(loadErr, os.ErrNotExist) {
			return loadErr
		}
		return fmt.Errorf("%w: stopped-target checkpoint requires an owner_drained checkpoint", ErrMigrationRolloutState)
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
		return fmt.Errorf("%w: stopped-target checkpoint requires owner_drained stage", ErrMigrationRolloutState)
	}
	target := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageTargetStopped, startedRollbackProofTarget, digest)
	return r.advanceStartedRollbackCheckpoint(ctx, path, target, &fence, false)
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
	// term/vote/log bytes after the last served write. The rebuild instead
	// requires the completion stable projection to equal the intent's stable
	// target-state digest.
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

// AdvanceStartedRollbackRetainedTargetProofCheckpointOffline is the crash
// counterpart used when the target stop already closed the source Authority
// writer. It rebuilds the exact proof from target-owned completions, binds it
// to the offline source fence, and advances only owner_drained to
// target_stopped. It never contacts an Authority or performs target Stop/Wait.
func (r *MigrationRollout) AdvanceStartedRollbackRetainedTargetProofCheckpointOffline(ctx context.Context, checkpointPath, retainedProofPath, targetIdentity, preStopFrontierSHA256 string, completions []MigrationStartedRollbackTargetCompletion) error {
	if ctx == nil {
		return fmt.Errorf("%w: offline retained target proof context is nil", ErrMigrationRolloutState)
	}
	proof, err := LoadMigrationStartedRollbackProof(retainedProofPath)
	if err != nil {
		return fmt.Errorf("%w: load offline retained target proof: %v", ErrMigrationRolloutProof, err)
	}
	if proof.Kind != startedRollbackProofTarget || proof.Target == nil {
		return fmt.Errorf("%w: offline retained target proof requires a target proof", ErrMigrationRolloutProof)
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
		return fmt.Errorf("%w: offline retained target proof requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	if len(completions) == 0 {
		return fmt.Errorf("%w: offline retained target proof has no completion evidence", ErrMigrationRolloutProof)
	}
	expected, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, targetIdentity, preStopFrontierSHA256, completions)
	if err != nil {
		return fmt.Errorf("%w: rebuild offline retained target proof: %v", ErrMigrationRolloutProof, err)
	}
	expectedDigest, err := MigrationStartedRollbackProofSHA256(expected)
	if err != nil {
		return err
	}
	retainedDigest, err := r.ValidateStartedRollbackProof(ctx, proof)
	if err != nil {
		return fmt.Errorf("%w: validate offline retained target proof: %v", ErrMigrationRolloutProof, err)
	}
	if retainedDigest != expectedDigest {
		return fmt.Errorf("%w: offline retained target proof differs from completion evidence", ErrMigrationRolloutProof)
	}
	return r.PersistStartedRollbackTargetProofCheckpointOffline(ctx, checkpointPath, proof)
}

// AdvanceStartedRollbackRetainedTargetProofCheckpointFromFence rebuilds the
// retained target proof from stopped-target completion evidence and validates
// it against the exact fence replicated to the stopped HashiCorp Authority
// roots. It performs no Authority RPC and no target Stop/Wait.
func (r *MigrationRollout) AdvanceStartedRollbackRetainedTargetProofCheckpointFromFence(ctx context.Context, checkpointPath, retainedProofPath, targetIdentity, preStopFrontierSHA256 string, completions []MigrationStartedRollbackTargetCompletion, fence cm.MigrationFence) error {
	if ctx == nil {
		return fmt.Errorf("%w: stopped-target retained proof context is nil", ErrMigrationRolloutState)
	}
	proof, err := LoadMigrationStartedRollbackProof(retainedProofPath)
	if err != nil {
		return fmt.Errorf("%w: load stopped-target retained proof: %v", ErrMigrationRolloutProof, err)
	}
	if proof.Kind != startedRollbackProofTarget || proof.Target == nil {
		return fmt.Errorf("%w: stopped-target retained proof requires a target proof", ErrMigrationRolloutProof)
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
		return fmt.Errorf("%w: stopped-target retained proof requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	if len(completions) == 0 {
		return fmt.Errorf("%w: stopped-target retained proof has no completion evidence", ErrMigrationRolloutProof)
	}
	expected, err := BuildMigrationStartedRollbackTargetProofFromCompletions(intent, targetIdentity, preStopFrontierSHA256, completions)
	if err != nil {
		return fmt.Errorf("%w: rebuild stopped-target retained proof: %v", ErrMigrationRolloutProof, err)
	}
	expectedDigest, err := MigrationStartedRollbackProofSHA256(expected)
	if err != nil {
		return err
	}
	retainedDigest, err := validateStartedRollbackProofAgainstFence(state, intent, proof, fence)
	if err != nil {
		return fmt.Errorf("%w: validate stopped-target retained proof: %v", ErrMigrationRolloutProof, err)
	}
	if retainedDigest != expectedDigest {
		return fmt.Errorf("%w: stopped-target retained proof differs from completion evidence", ErrMigrationRolloutProof)
	}
	return r.PersistStartedRollbackTargetProofCheckpointFromFence(ctx, checkpointPath, proof, fence)
}
