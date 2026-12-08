package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

// StartedRollbackExecutor is the callback boundary for a started rollback.
// Callers own the authenticated owner/target lifecycle clients; this type only
// orders their responses, the Authority operation hold, and the durable
// checkpoint. Every callback runs outside the rollout flock.
//
// Begin is used only before HoldStarted. LiveStatus is used for retries while
// the operation is active and may return a token-absent End observation after
// an End acknowledgement was lost. EndStatus is the explicit recovery path
// once HoldEnded is already durable. QuarantineMember must be idempotent for
// the member ID and target proof digest because a crash can occur before its
// checkpoint write; QuarantineMembers must be idempotent for the pending set
// for the same reason.
type StartedRollbackExecutor struct {
	Rollout        *MigrationRollout
	CheckpointPath string
	// OwnerDrain holds or revalidates the authenticated owner drain for the
	// complete attempt. The exact operation binds its lease to the same
	// Authority token; all other callbacks run inside this scope and outside
	// the rollout flock.
	OwnerDrain  func(context.Context, cm.MigrationOperation, func(context.Context) error) error
	Begin       func(context.Context) (cm.MigrationAdminResult, error)
	LiveStatus  func(context.Context) (cm.MigrationAdminResult, error)
	OwnerProof  func(context.Context) (MigrationStartedRollbackProof, error)
	TargetProof func(context.Context) (MigrationStartedRollbackProof, error)
	// TargetCompletions is an alternative to TargetProof. The callback must
	// return every caller-owned post-stop completion marker; the executor
	// canonicalizes them with TargetIdentity and PreStopFrontierSHA256 before
	// validating and checkpointing the resulting proof.
	TargetCompletions func(context.Context) ([]MigrationStartedRollbackTargetCompletion, error)
	// TargetCompletionDirectories and TargetIntentDirectories are a manifest-
	// bound alternative to TargetCompletions. Each map must contain exactly one
	// directory for every member in the configured HashiCorp target manifest.
	// The executor loads the canonical stop intents/completions and then uses
	// the same proof adapter as the callback path; directory maps never grant
	// authority for weighted or another destination engine.
	TargetCompletionDirectories map[string]string
	TargetIntentDirectories     map[string]string
	TargetIdentity              string
	PreStopFrontierSHA256       string
	QuarantineMember            func(context.Context, MigrationStartedRollbackMemberProof) error
	// QuarantineMembers may validate and move the complete pending member set
	// in one idempotent attempt. The executor records all pending members only
	// after this callback succeeds, preserving retry safety if a partial move
	// or checkpoint write fails.
	QuarantineMembers func(context.Context, []MigrationStartedRollbackMemberProof) error
	End               func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
	EndStatus         func(context.Context) (cm.MigrationAdminResult, error)
}

// startedRollbackInventoryKey carries the proved post-stop inventory digest to
// quarantine callbacks. Quarantine must reproduce the exact bytes the target
// proof observed, which cannot be predicted from a pre-stop baseline because a
// graceful Raft stop rewrites term/vote/log state.
type startedRollbackInventoryKey struct{}

// StartedRollbackTargetInventoryContext binds the proved post-stop inventory
// digest for quarantine callbacks. It is process-local input, not a proof: the
// quarantine adapter still re-inspects the roots and compares the aggregate.
func StartedRollbackTargetInventoryContext(ctx context.Context, digest string) context.Context {
	return context.WithValue(ctx, startedRollbackInventoryKey{}, digest)
}

// StartedRollbackTargetInventoryDigest returns the proof-bound post-stop
// inventory digest, when the caller supplied one.
func StartedRollbackTargetInventoryDigest(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	digest, ok := ctx.Value(startedRollbackInventoryKey{}).(string)
	return digest, ok && digest != ""
}

// Run advances one retryable started rollback attempt. Missing callbacks fail
// closed at the stage where they are required; status-only callbacks never
// manufacture owner-drained or target-stopped proof. OwnerDrain encloses the
// complete attempt, including Authority End, so a one-shot owner proof cannot
// be mistaken for a drain lease.
func (e *StartedRollbackExecutor) Run(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: started rollback executor context is nil", ErrMigrationRolloutState)
	}
	if e == nil || e.Rollout == nil {
		return fmt.Errorf("%w: started rollback executor rollout is nil", ErrMigrationRolloutState)
	}
	if err := e.Rollout.validateManagedPaths(); err != nil {
		return err
	}
	if err := validateMigrationRolloutPath("started rollback checkpoint", e.CheckpointPath); err != nil {
		return err
	}
	state, checkpoint, checkpointExists, err := e.snapshot()
	if err != nil {
		return err
	}
	if state.StartedRollbackIntent == nil {
		return fmt.Errorf("%w: started rollback intent is missing", ErrMigrationRolloutState)
	}
	if state.Phase != migrationRolloutPhaseRoll {
		return fmt.Errorf("%w: started rollback requires rollback_in_progress phase", ErrMigrationRolloutState)
	}
	if checkpointExists && checkpoint.Stage == startedRollbackStageClosed {
		return nil
	}
	if e.OwnerDrain == nil {
		return fmt.Errorf("%w: owner drain callback is required", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	operation := cm.MigrationOperation{MigrationID: intent.MigrationID, Token: intent.OperationToken, FenceSHA256: intent.OperationFenceSHA256}
	return e.OwnerDrain(ctx, operation, func(runCtx context.Context) error {
		return e.run(runCtx, operation)
	})
}

func (e *StartedRollbackExecutor) run(ctx context.Context, expected cm.MigrationOperation) error {
	if ctx == nil {
		return fmt.Errorf("%w: started rollback executor context is nil", ErrMigrationRolloutState)
	}
	if e == nil || e.Rollout == nil {
		return fmt.Errorf("%w: started rollback executor rollout is nil", ErrMigrationRolloutState)
	}
	if err := e.Rollout.validateManagedPaths(); err != nil {
		return err
	}
	if err := validateMigrationRolloutPath("started rollback checkpoint", e.CheckpointPath); err != nil {
		return err
	}
	state, checkpoint, checkpointExists, err := e.snapshot()
	if err != nil {
		return err
	}
	if state.StartedRollbackIntent == nil {
		return fmt.Errorf("%w: started rollback intent is missing", ErrMigrationRolloutState)
	}
	if state.Phase != migrationRolloutPhaseRoll {
		return fmt.Errorf("%w: started rollback requires rollback_in_progress phase", ErrMigrationRolloutState)
	}
	if checkpointExists && checkpoint.Stage == startedRollbackStageClosed {
		return nil
	}
	intent := *state.StartedRollbackIntent
	operation := cm.MigrationOperation{MigrationID: intent.MigrationID, Token: intent.OperationToken, FenceSHA256: intent.OperationFenceSHA256}
	if operation != expected {
		return fmt.Errorf("%w: owner drain operation differs from durable started rollback intent", ErrMigrationRolloutState)
	}

	if intent.HoldEnded {
		if checkpoint == nil || startedRollbackCheckpointStageIndex(checkpoint.Stage) < startedRollbackCheckpointStageIndex(startedRollbackStageQuarantine) {
			return fmt.Errorf("%w: ended started rollback lacks a completed quarantine checkpoint", ErrMigrationRolloutState)
		}
		return e.finishEnded(ctx, checkpoint, operation)
	}

	liveBegin, ended, err := e.acquireLiveOperation(ctx, intent, operation)
	if err != nil {
		return err
	}
	if ended {
		if checkpoint == nil || startedRollbackCheckpointStageIndex(checkpoint.Stage) < startedRollbackCheckpointStageIndex(startedRollbackStageQuarantine) {
			return fmt.Errorf("%w: Authority operation ended before quarantine completed", ErrMigrationRolloutState)
		}
		return e.finishEndedResult(ctx, checkpoint, operation, liveBegin)
	}

	if checkpoint == nil {
		prepared := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStagePrepared, "", "")
		if err := e.Rollout.AdvanceStartedRollbackCheckpointResult(ctx, e.CheckpointPath, prepared, liveBegin); err != nil {
			return err
		}
		_, checkpoint, _, err = e.snapshot()
		if err != nil {
			return err
		}
	}
	if checkpoint == nil {
		return fmt.Errorf("%w: prepared checkpoint was not persisted", ErrMigrationRolloutState)
	}
	stage := startedRollbackCheckpointStageIndex(checkpoint.Stage)
	if stage < startedRollbackCheckpointStageIndex(startedRollbackStageOwnerDrained) {
		if e.OwnerProof == nil {
			return fmt.Errorf("%w: owner proof callback is required", ErrMigrationRolloutProof)
		}
		proof, err := e.OwnerProof(ctx)
		if err != nil {
			return err
		}
		digest, err := e.Rollout.ValidateStartedRollbackProofResult(ctx, proof, liveBegin)
		if err != nil {
			return err
		}
		owner := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageOwnerDrained, startedRollbackProofOwner, digest)
		if err := e.Rollout.AdvanceStartedRollbackCheckpointResult(ctx, e.CheckpointPath, owner, liveBegin); err != nil {
			return err
		}
		_, checkpoint, _, err = e.snapshot()
		if err != nil {
			return err
		}
		stage = startedRollbackCheckpointStageIndex(checkpoint.Stage)
	}

	targetProof, err := e.targetProof(ctx, intent)
	if err != nil {
		return err
	}
	targetDigest, err := e.Rollout.ValidateStartedRollbackProofResult(ctx, targetProof, liveBegin)
	if err != nil {
		return err
	}
	if targetProof.Target == nil {
		return fmt.Errorf("%w: target proof payload is missing", ErrMigrationRolloutProof)
	}
	if err := e.validateTargetManifest(state, targetProof); err != nil {
		return err
	}
	if stage < startedRollbackCheckpointStageIndex(startedRollbackStageTargetStopped) {
		target := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageTargetStopped, startedRollbackProofTarget, targetDigest)
		if err := e.Rollout.AdvanceStartedRollbackCheckpointResult(ctx, e.CheckpointPath, target, liveBegin); err != nil {
			return err
		}
		_, checkpoint, _, err = e.snapshot()
		if err != nil {
			return err
		}
	}
	if checkpoint == nil {
		return fmt.Errorf("%w: target checkpoint was not persisted", ErrMigrationRolloutState)
	}
	if checkpoint.ProofSHA256 != targetDigest {
		return fmt.Errorf("%w: target proof changed after checkpoint", ErrMigrationRolloutProof)
	}
	if startedRollbackCheckpointStageIndex(checkpoint.Stage) < startedRollbackCheckpointStageIndex(startedRollbackStageQuarantine) {
		quarantine := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageQuarantine, startedRollbackProofTarget, targetDigest)
		if err := e.Rollout.AdvanceStartedRollbackCheckpointResult(ctx, e.CheckpointPath, quarantine, liveBegin); err != nil {
			return err
		}
		_, checkpoint, _, err = e.snapshot()
		if err != nil {
			return err
		}
	}

	completed := make(map[string]struct{}, len(checkpoint.CompletedMemberIDs))
	for _, memberID := range checkpoint.CompletedMemberIDs {
		completed[memberID] = struct{}{}
	}
	if e.QuarantineMembers != nil {
		pending := make([]MigrationStartedRollbackMemberProof, 0, len(targetProof.Target.Members))
		for _, member := range targetProof.Target.Members {
			if _, ok := completed[member.MemberID]; !ok {
				pending = append(pending, member)
			}
		}
		if len(pending) != 0 {
			if err := e.QuarantineMembers(StartedRollbackTargetInventoryContext(ctx, targetProof.Target.PostStopInventorySHA256), pending); err != nil {
				return err
			}
			for _, member := range pending {
				checkpoint.CompletedMemberIDs = append(checkpoint.CompletedMemberIDs, member.MemberID)
				completed[member.MemberID] = struct{}{}
			}
			if err := e.Rollout.AdvanceStartedRollbackCheckpointResult(ctx, e.CheckpointPath, *checkpoint, liveBegin); err != nil {
				return err
			}
		}
	}
	for _, member := range targetProof.Target.Members {
		if _, ok := completed[member.MemberID]; ok {
			continue
		}
		if e.QuarantineMember == nil {
			return fmt.Errorf("%w: quarantine callback is required", ErrMigrationRolloutState)
		}
		if err := e.QuarantineMember(StartedRollbackTargetInventoryContext(ctx, targetProof.Target.PostStopInventorySHA256), member); err != nil {
			return err
		}
		checkpoint.CompletedMemberIDs = append(checkpoint.CompletedMemberIDs, member.MemberID)
		if err := e.Rollout.AdvanceStartedRollbackCheckpointResult(ctx, e.CheckpointPath, *checkpoint, liveBegin); err != nil {
			return err
		}
		completed[member.MemberID] = struct{}{}
	}
	if len(completed) != len(targetProof.Target.Members) {
		return fmt.Errorf("%w: target quarantine member set is incomplete", ErrMigrationRolloutState)
	}
	if e.End == nil {
		return fmt.Errorf("%w: Authority End callback is required", ErrMigrationRolloutState)
	}
	endResult, err := e.End(ctx, operation)
	if err != nil {
		return err
	}
	return e.finishEndedResult(ctx, checkpoint, operation, endResult)
}

func (e *StartedRollbackExecutor) validateTargetManifest(state migrationRolloutState, proof MigrationStartedRollbackProof) error {
	if state.Destination.Engine != cm.EngineHashiCorpRaft {
		return nil
	}
	path := e.Rollout.cfg.HashiCorpTargetManifestPath
	if path == "" {
		return fmt.Errorf("%w: HashiCorp started rollback requires a target manifest", ErrMigrationRolloutProof)
	}
	manifest, err := cm.LoadHashiCorpTargetManifest(path)
	if err != nil {
		return fmt.Errorf("%w: load HashiCorp target manifest for started rollback: %v", ErrMigrationRolloutProof, err)
	}
	if manifest.MigrationID != state.HashiCorpTargetID || manifest.TargetDigest != state.HashiCorpTargetDigest {
		return fmt.Errorf("%w: target manifest differs from durable rollout target identity", ErrMigrationRolloutProof)
	}
	memberIDs := make([]string, 0, len(manifest.Members))
	for _, member := range manifest.Members {
		memberIDs = append(memberIDs, member.NodeID)
	}
	want, err := MigrationStartedRollbackMemberSetSHA256(memberIDs)
	if err != nil {
		return err
	}
	if proof.Target == nil || proof.Target.MemberSetSHA256 != want {
		return fmt.Errorf("%w: target proof member set differs from authenticated target manifest", ErrMigrationRolloutProof)
	}
	return nil
}

func (e *StartedRollbackExecutor) targetProof(ctx context.Context, intent MigrationStartedRollbackIntent) (MigrationStartedRollbackProof, error) {
	mapSource := e.TargetCompletionDirectories != nil || e.TargetIntentDirectories != nil
	if mapSource && (e.TargetCompletionDirectories == nil || e.TargetIntentDirectories == nil) {
		return MigrationStartedRollbackProof{}, fmt.Errorf("%w: target completion and intent directory maps must be configured together", ErrMigrationRolloutProof)
	}
	sources := 0
	if e.TargetProof != nil {
		sources++
	}
	if e.TargetCompletions != nil {
		sources++
	}
	if mapSource {
		sources++
	}
	if sources != 1 {
		return MigrationStartedRollbackProof{}, fmt.Errorf("%w: exactly one target proof, target completions callback, or manifest-bound completion maps is required", ErrMigrationRolloutProof)
	}
	if e.TargetProof != nil {
		return e.TargetProof(ctx)
	}
	var completions []MigrationStartedRollbackTargetCompletion
	if e.TargetCompletions != nil {
		var err error
		completions, err = e.TargetCompletions(ctx)
		if err != nil {
			return MigrationStartedRollbackProof{}, err
		}
	} else {
		if intent.Destination.Engine != cm.EngineHashiCorpRaft {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: manifest-bound target completion maps require HashiCorp destination", ErrMigrationRolloutProof)
		}
		if e.Rollout == nil {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: manifest-bound target completion maps require rollout configuration", ErrMigrationRolloutProof)
		}
		path := e.Rollout.cfg.HashiCorpTargetManifestPath
		if path == "" {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: manifest-bound target completion maps require a HashiCorp target manifest", ErrMigrationRolloutProof)
		}
		manifest, err := cm.LoadHashiCorpTargetManifest(path)
		if err != nil {
			return MigrationStartedRollbackProof{}, fmt.Errorf("%w: load HashiCorp target manifest for completion maps: %v", ErrMigrationRolloutProof, err)
		}
		var loadErr error
		completions, loadErr = LoadMigrationStartedRollbackTargetCompletionsForManifest(manifest, e.TargetCompletionDirectories, e.TargetIntentDirectories)
		if loadErr != nil {
			return MigrationStartedRollbackProof{}, loadErr
		}
	}
	return BuildMigrationStartedRollbackTargetProofFromCompletions(intent, e.TargetIdentity, e.PreStopFrontierSHA256, completions)
}

func (e *StartedRollbackExecutor) acquireLiveOperation(ctx context.Context, intent MigrationStartedRollbackIntent, operation cm.MigrationOperation) (cm.MigrationAdminResult, bool, error) {
	if intent.HoldStarted {
		if e.LiveStatus == nil {
			return cm.MigrationAdminResult{}, false, fmt.Errorf("%w: live Authority status callback is required", ErrMigrationRolloutState)
		}
		result, err := e.LiveStatus(ctx)
		if err != nil {
			return cm.MigrationAdminResult{}, false, err
		}
		if result.Operation == nil && result.Fence != nil && result.Fence.OperationToken == "" {
			if err := cm.ValidateMigrationOperationEndResult(result, operation); err != nil {
				return cm.MigrationAdminResult{}, false, fmt.Errorf("%w: validate ended live Authority status: %v", ErrMigrationRolloutProof, err)
			}
			return result, true, nil
		}
		if err := e.Rollout.BindStartedRollbackOperationResult(ctx, result); err != nil {
			return cm.MigrationAdminResult{}, false, err
		}
		return result, false, nil
	}
	if e.Begin == nil {
		return cm.MigrationAdminResult{}, false, fmt.Errorf("%w: Authority Begin callback is required", ErrMigrationRolloutState)
	}
	result, err := e.Begin(ctx)
	if err != nil {
		// A Begin RPC may have committed the durable hold before its response
		// was lost. A live status read can recover that exact operation without
		// minting another token; otherwise retain the original Begin error.
		if e.LiveStatus == nil {
			return cm.MigrationAdminResult{}, false, err
		}
		status, statusErr := e.LiveStatus(ctx)
		if statusErr != nil {
			return cm.MigrationAdminResult{}, false, fmt.Errorf("%w: begin response lost and live status failed: %v", err, statusErr)
		}
		if status.Operation == nil || status.Fence == nil || status.Fence.OperationToken != operation.Token {
			return cm.MigrationAdminResult{}, false, err
		}
		if bindErr := e.Rollout.BindStartedRollbackOperationResult(ctx, status); bindErr != nil {
			return cm.MigrationAdminResult{}, false, bindErr
		}
		return status, false, nil
	}
	if err := e.Rollout.BindStartedRollbackOperationResult(ctx, result); err != nil {
		return cm.MigrationAdminResult{}, false, err
	}
	return result, false, nil
}

func (e *StartedRollbackExecutor) finishEnded(ctx context.Context, checkpoint *MigrationStartedRollbackCheckpoint, operation cm.MigrationOperation) error {
	if e.EndStatus == nil {
		return fmt.Errorf("%w: ended Authority status callback is required", ErrMigrationRolloutState)
	}
	result, err := e.EndStatus(ctx)
	if err != nil {
		return err
	}
	return e.finishEndedResult(ctx, checkpoint, operation, result)
}

func (e *StartedRollbackExecutor) finishEndedResult(ctx context.Context, checkpoint *MigrationStartedRollbackCheckpoint, operation cm.MigrationOperation, result cm.MigrationAdminResult) error {
	if err := e.Rollout.ObserveStartedRollbackOperationResult(ctx, operation, result); err != nil {
		return err
	}
	state, next, exists, err := e.snapshot()
	if err != nil {
		return err
	}
	if !exists || next == nil {
		return fmt.Errorf("%w: ended checkpoint is missing", ErrMigrationRolloutState)
	}
	if next.Stage == startedRollbackStageQuarantine {
		holdEnded := makeStartedRollbackExecutorCheckpoint(*state.StartedRollbackIntent, startedRollbackStageHoldEnded, startedRollbackProofTarget, next.ProofSHA256, next.CompletedMemberIDs...)
		if err := e.Rollout.AdvanceStartedRollbackCheckpointEndResult(ctx, e.CheckpointPath, holdEnded, operation, result); err != nil {
			return err
		}
		next = &holdEnded
	}
	if next.Stage == startedRollbackStageHoldEnded {
		closed := *next
		closed.Stage = startedRollbackStageClosed
		return e.Rollout.AdvanceStartedRollbackCheckpointEndResult(ctx, e.CheckpointPath, closed, operation, result)
	}
	if next.Stage != startedRollbackStageClosed {
		return fmt.Errorf("%w: ended checkpoint stage is %q", ErrMigrationRolloutState, next.Stage)
	}
	return nil
}

func (e *StartedRollbackExecutor) snapshot() (migrationRolloutState, *MigrationStartedRollbackCheckpoint, bool, error) {
	var state migrationRolloutState
	release, err := utils.LockState(e.Rollout.cfg.StatePath)
	if err != nil {
		return state, nil, false, err
	}
	state, exists, err := readMigrationRolloutState(e.Rollout.cfg.StatePath)
	release()
	if err != nil {
		return state, nil, false, err
	}
	if !exists {
		return state, nil, false, ErrMigrationRolloutState
	}
	checkpoint, err := LoadMigrationStartedRollbackCheckpoint(e.CheckpointPath)
	if err == nil {
		return state, &checkpoint, true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return state, nil, false, nil
	}
	return state, nil, false, err
}

func makeStartedRollbackExecutorCheckpoint(intent MigrationStartedRollbackIntent, stage, kind, proofSHA string, completed ...string) MigrationStartedRollbackCheckpoint {
	return MigrationStartedRollbackCheckpoint{
		Format: startedRollbackCheckpointFormat, FormatVersion: startedRollbackCheckpointVersion,
		Stage: stage, MigrationID: intent.MigrationID, AuthorityMigrationID: intent.AuthorityMigrationID,
		NativeMigrationID: intent.NativeMigrationID, Destination: intent.Destination,
		OperationToken: intent.OperationToken, SourceFenceSHA256: intent.SourceFenceSHA256,
		OperationFenceSHA256: intent.OperationFenceSHA256, ProofKind: kind, ProofSHA256: proofSHA,
		CompletedMemberIDs: completed,
	}
}
