package clusterruntime

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

const (
	startedRollbackIntentFormat = "compactfs-migration-started-rollback-intent"
	// Version 2 adds the stable target-state projection that is invariant
	// across serving writes and a graceful Raft stop. Version 1 intents remain
	// readable, but cannot produce a target proof because they lack that
	// projection.
	startedRollbackIntentVersion   = uint32(2)
	startedRollbackIntentVersionV1 = uint32(1)
)

// retireServingTargetProof removes the prior serving target proof when a
// started rollback moves the durable state out of serve. The roll state
// invariant forbids a target proof; the rollback intent binds the exact
// target-state digest and the serving evidence remains in its own artifacts.
func retireServingTargetProof(state *migrationRolloutState) {
	if state.Phase != migrationRolloutPhaseServe {
		return
	}
	state.Proof = MigrationTargetProof{}
	state.ProofSHA256 = ""
}

// MigrationStartedRollbackIntent is the durable hand-off between a started
// target rollback coordinator and the Authority operation hold. It is an
// intent/checkpoint only: target drain proof and the source Authority RPC are
// deliberately separate executor steps.
type MigrationStartedRollbackIntent struct {
	Format                     string             `json:"format"`
	ProtocolVersion            uint32             `json:"protocol_version"`
	OriginPhase                string             `json:"origin_phase"`
	MigrationID                string             `json:"migration_id"`
	AuthorityMigrationID       string             `json:"authority_migration_id"`
	NativeMigrationID          string             `json:"native_migration_id"`
	Destination                cm.MigrationEngine `json:"destination"`
	SourceFenceSHA256          string             `json:"source_fence_sha256"`
	OperationToken             string             `json:"operation_token"`
	OperationFenceSHA256       string             `json:"operation_fence_sha256"`
	TargetStateDigest          string             `json:"target_state_digest"`
	TargetStableStateDigest    string             `json:"target_stable_state_digest,omitempty"`
	AuthorityDestinationSHA256 string             `json:"authority_destination_sha256"`
	AuthorityQuarantineSHA256  string             `json:"authority_quarantine_sha256"`
	HoldStarted                bool               `json:"hold_started,omitempty"`
	HoldEnded                  bool               `json:"hold_ended,omitempty"`
}

func cloneStartedRollbackIntent(in *MigrationStartedRollbackIntent) *MigrationStartedRollbackIntent {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}

func validateStartedRollbackDigest(label, digest string) error {
	if len(digest) != 64 || strings.ToLower(digest) != digest {
		return fmt.Errorf("%w: invalid started rollback %s digest", ErrMigrationRolloutState, label)
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return fmt.Errorf("%w: invalid started rollback %s digest", ErrMigrationRolloutState, label)
	}
	return nil
}

func (intent MigrationStartedRollbackIntent) validate(state migrationRolloutState) error {
	if intent.Format != startedRollbackIntentFormat ||
		(intent.ProtocolVersion != startedRollbackIntentVersionV1 && intent.ProtocolVersion != startedRollbackIntentVersion) ||
		intent.MigrationID != state.MigrationID || intent.AuthorityMigrationID != state.AuthorityMigrationID ||
		intent.NativeMigrationID != state.NativeMigrationID || intent.Destination != state.Destination ||
		!state.StartAttempted || state.Phase != migrationRolloutPhaseRoll ||
		state.RollbackOriginPhase != intent.OriginPhase {
		return ErrMigrationRolloutState
	}
	if intent.ProtocolVersion == startedRollbackIntentVersion {
		if err := validateStartedRollbackDigest("target stable state", intent.TargetStableStateDigest); err != nil {
			return err
		}
	} else if intent.TargetStableStateDigest != "" {
		return fmt.Errorf("%w: legacy started rollback intent v1 cannot carry a stable target-state digest", ErrMigrationRolloutState)
	}
	switch intent.OriginPhase {
	case migrationRolloutPhaseTarget, migrationRolloutPhaseReleasePending, migrationRolloutPhaseServe:
	default:
		return ErrMigrationRolloutState
	}
	for label, digest := range map[string]string{
		"source fence": intent.SourceFenceSHA256, "operation fence": intent.OperationFenceSHA256,
		"target state": intent.TargetStateDigest, "authority destination": intent.AuthorityDestinationSHA256,
		"authority quarantine": intent.AuthorityQuarantineSHA256,
	} {
		if err := validateStartedRollbackDigest(label, digest); err != nil {
			return err
		}
	}
	if err := validateStartedRollbackToken(intent.OperationToken); err != nil {
		return err
	}
	if intent.HoldEnded && !intent.HoldStarted {
		return ErrMigrationRolloutState
	}
	return nil
}

func validateStartedRollbackToken(token string) error {
	if len(token) != 64 || strings.ToLower(token) != token {
		return fmt.Errorf("%w: invalid started rollback operation token", ErrMigrationRolloutState)
	}
	if _, err := hex.DecodeString(token); err != nil {
		return fmt.Errorf("%w: invalid started rollback operation token", ErrMigrationRolloutState)
	}
	return nil
}

// PrepareStartedRollbackIntent publishes the nested durable intent and moves the
// rollout into rollback_in_progress. It does not contact Authority or run a
// target command; a later executor must bind the exact operation token before
// doing either side effect. Repeating the exact intent is idempotent.
func (r *MigrationRollout) PrepareStartedRollbackIntent(ctx context.Context, intent MigrationStartedRollbackIntent) error {
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return err
	}
	if err := r.validateStateConfig(state); err != nil {
		return err
	}
	if intent.Format == "" {
		intent.Format, intent.ProtocolVersion = startedRollbackIntentFormat, startedRollbackIntentVersion
	}
	if intent.OriginPhase == "" {
		if state.StartedRollbackIntent != nil {
			intent.OriginPhase = state.StartedRollbackIntent.OriginPhase
		} else {
			intent.OriginPhase = state.Phase
		}
	}
	if state.StartedRollbackIntent != nil {
		if *state.StartedRollbackIntent != intent {
			return fmt.Errorf("%w: started rollback intent differs", ErrMigrationRolloutState)
		}
		return nil
	}
	if intent.HoldStarted || intent.HoldEnded {
		return fmt.Errorf("%w: prepare cannot claim an Authority operation hold", ErrMigrationRolloutState)
	}
	if !state.StartAttempted || (state.Phase != migrationRolloutPhaseTarget && state.Phase != migrationRolloutPhaseReleasePending && state.Phase != migrationRolloutPhaseServe) {
		return fmt.Errorf("%w: started rollback requires target, release_pending or serving state", ErrMigrationRolloutState)
	}
	retireServingTargetProof(&state)
	fence, err := cm.ReadMigrationFence(r.cfg.AuthoritySourceDirectory, state.MigrationID)
	if err != nil {
		return fmt.Errorf("%w: read source fence for started rollback intent: %v", ErrMigrationRolloutProof, err)
	}
	if fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination || fence.OperationToken != intent.OperationToken {
		return fmt.Errorf("%w: source fence does not match started rollback intent", ErrMigrationRolloutProof)
	}
	fenceDigest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		return fmt.Errorf("%w: digest source fence for started rollback intent: %v", ErrMigrationRolloutProof, err)
	}
	if intent.SourceFenceSHA256 != fenceDigest || intent.OperationFenceSHA256 != fenceDigest {
		return fmt.Errorf("%w: source fence digest does not match started rollback intent", ErrMigrationRolloutProof)
	}
	state.RollbackOriginPhase = state.Phase
	state.Phase = migrationRolloutPhaseRoll
	state.StartedRollbackIntent = &intent
	if err := intent.validate(state); err != nil {
		return fmt.Errorf("%w: validate started rollback intent: %v", ErrMigrationRolloutState, err)
	}
	return writeMigrationRolloutState(r.cfg.StatePath, state)
}

// PrepareStartedRollbackIntentResult publishes a started-rollback intent from
// an authenticated live Authority Begin response. It performs the same
// durable state transition as PrepareStartedRollbackIntent, but validates the
// response's fence and operation instead of reopening the source bbolt store.
// This lets a live Authority remain open while the coordinator binds the
// exact token and fence digest; it does not create owner drain or target proof.
func (r *MigrationRollout) PrepareStartedRollbackIntentResult(ctx context.Context, intent MigrationStartedRollbackIntent, result cm.MigrationAdminResult) error {
	_ = ctx
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	if result.Operation == nil || result.Fence == nil {
		return fmt.Errorf("%w: live operation begin response lacks fence or operation", ErrMigrationRolloutProof)
	}
	operation := *result.Operation
	if err := cm.ValidateMigrationOperationBeginResult(result, operation); err != nil {
		return fmt.Errorf("%w: validate live operation begin response: %v", ErrMigrationRolloutProof, err)
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return err
	}
	if err := r.validateStateConfig(state); err != nil {
		return err
	}
	if intent.Format == "" {
		intent.Format, intent.ProtocolVersion = startedRollbackIntentFormat, startedRollbackIntentVersion
	}
	if intent.OriginPhase == "" {
		if state.StartedRollbackIntent != nil {
			intent.OriginPhase = state.StartedRollbackIntent.OriginPhase
		} else {
			intent.OriginPhase = state.Phase
		}
	}
	if state.StartedRollbackIntent != nil {
		if *state.StartedRollbackIntent != intent {
			return fmt.Errorf("%w: started rollback intent differs", ErrMigrationRolloutState)
		}
		return nil
	}
	if intent.HoldStarted || intent.HoldEnded {
		return fmt.Errorf("%w: prepare cannot claim an Authority operation hold", ErrMigrationRolloutState)
	}
	if !state.StartAttempted || (state.Phase != migrationRolloutPhaseTarget && state.Phase != migrationRolloutPhaseReleasePending && state.Phase != migrationRolloutPhaseServe) {
		return fmt.Errorf("%w: started rollback requires target, release_pending or serving state", ErrMigrationRolloutState)
	}
	fence := *result.Fence
	if fence.MigrationID != state.MigrationID || fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination {
		return fmt.Errorf("%w: live operation begin fence identity differs from rollout state", ErrMigrationRolloutProof)
	}
	fenceDigest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		return fmt.Errorf("%w: digest live operation begin fence: %v", ErrMigrationRolloutProof, err)
	}
	if operation.MigrationID != intent.MigrationID || operation.Token != intent.OperationToken || operation.FenceSHA256 != intent.OperationFenceSHA256 || fence.OperationToken != intent.OperationToken || intent.SourceFenceSHA256 != fenceDigest || intent.OperationFenceSHA256 != fenceDigest {
		return fmt.Errorf("%w: live operation begin differs from started rollback intent", ErrMigrationRolloutProof)
	}
	retireServingTargetProof(&state)
	state.RollbackOriginPhase = state.Phase
	state.Phase = migrationRolloutPhaseRoll
	state.StartedRollbackIntent = &intent
	if err := intent.validate(state); err != nil {
		return fmt.Errorf("%w: validate started rollback intent: %v", ErrMigrationRolloutState, err)
	}
	return writeMigrationRolloutState(r.cfg.StatePath, state)
}

// BindStartedRollbackOperation records the exact Authority response after a
// caller-owned BeginMigrationOperation. This step is intentionally separate
// from PrepareStartedRollbackIntent so a response-loss retry can compare the
// same token and fence digest without minting local authority.
func (r *MigrationRollout) BindStartedRollbackOperation(ctx context.Context, operation cm.MigrationOperation) error {
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return err
	}
	if err := r.validateStateConfig(state); err != nil {
		return err
	}
	if state.StartedRollbackIntent == nil {
		return fmt.Errorf("%w: started rollback intent is missing", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	if intent.HoldEnded {
		return fmt.Errorf("%w: ended Authority operation hold cannot be rebound", ErrMigrationRolloutState)
	}
	if operation.MigrationID != intent.MigrationID || operation.Token != intent.OperationToken || operation.FenceSHA256 != intent.OperationFenceSHA256 {
		return fmt.Errorf("%w: started rollback operation differs from durable intent", ErrMigrationRolloutState)
	}
	fence, err := cm.ReadMigrationFence(r.cfg.AuthoritySourceDirectory, state.MigrationID)
	if err != nil {
		return fmt.Errorf("%w: read source fence for started rollback operation: %v", ErrMigrationRolloutProof, err)
	}
	if fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination || fence.OperationToken != operation.Token {
		return fmt.Errorf("%w: source fence does not match started rollback operation", ErrMigrationRolloutProof)
	}
	fenceDigest, err := cm.MigrationFenceSHA256(fence)
	if err != nil || fenceDigest != operation.FenceSHA256 {
		return fmt.Errorf("%w: source fence digest does not match started rollback operation", ErrMigrationRolloutProof)
	}
	intent.HoldStarted = true
	if err := intent.validate(state); err != nil {
		return fmt.Errorf("%w: validate bound started rollback intent: %v", ErrMigrationRolloutState, err)
	}
	state.StartedRollbackIntent = &intent
	return writeMigrationRolloutState(r.cfg.StatePath, state)
}

// BindStartedRollbackOperationResult consumes the authenticated live response
// from BeginMigrationOperation. Unlike BindStartedRollbackOperation it does
// not reopen the source bbolt database, so the Authority writer may remain
// live while the executor advances its checkpoint.
func (r *MigrationRollout) BindStartedRollbackOperationResult(ctx context.Context, result cm.MigrationAdminResult) error {
	_ = ctx
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return err
	}
	if err := r.validateStateConfig(state); err != nil {
		return err
	}
	if state.StartedRollbackIntent == nil {
		return fmt.Errorf("%w: started rollback intent is missing", ErrMigrationRolloutState)
	}
	if result.Operation == nil {
		return fmt.Errorf("%w: live operation begin response lacks operation", ErrMigrationRolloutProof)
	}
	if err := cm.ValidateMigrationOperationBeginResult(result, *result.Operation); err != nil {
		return fmt.Errorf("%w: validate live operation begin response: %v", ErrMigrationRolloutProof, err)
	}
	operation := *result.Operation
	intent := *state.StartedRollbackIntent
	if intent.HoldEnded {
		return fmt.Errorf("%w: ended Authority operation hold cannot be rebound", ErrMigrationRolloutState)
	}
	if operation.MigrationID != intent.MigrationID || operation.Token != intent.OperationToken || operation.FenceSHA256 != intent.OperationFenceSHA256 {
		return fmt.Errorf("%w: started rollback operation differs from durable intent", ErrMigrationRolloutState)
	}
	intent.HoldStarted = true
	if err := intent.validate(state); err != nil {
		return fmt.Errorf("%w: validate bound started rollback intent: %v", ErrMigrationRolloutState, err)
	}
	state.StartedRollbackIntent = &intent
	return writeMigrationRolloutState(r.cfg.StatePath, state)
}

// ObserveStartedRollbackOperation confirms an ambiguous EndMigrationOperation
// response from the durable source fence. It records HoldEnded only after the
// operation token is absent and the immutable fence digest still matches. A
// live token is not treated as success, and a missing or replaced fence fails
// closed. Repeating the observation after the same durable end is idempotent.
func (r *MigrationRollout) ObserveStartedRollbackOperation(ctx context.Context, operation cm.MigrationOperation) error {
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return err
	}
	if err := r.validateStateConfig(state); err != nil {
		return err
	}
	if state.StartedRollbackIntent == nil {
		return fmt.Errorf("%w: started rollback intent is missing", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	if operation.MigrationID != intent.MigrationID || operation.Token != intent.OperationToken || operation.FenceSHA256 != intent.OperationFenceSHA256 {
		return fmt.Errorf("%w: started rollback operation differs from durable intent", ErrMigrationRolloutState)
	}
	if !intent.HoldStarted {
		return fmt.Errorf("%w: started rollback operation was not bound", ErrMigrationRolloutState)
	}
	fence, err := cm.ReadMigrationFence(r.cfg.AuthoritySourceDirectory, state.MigrationID)
	if err != nil {
		return fmt.Errorf("%w: read source fence after started rollback operation: %v", ErrMigrationRolloutProof, err)
	}
	if fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination {
		return fmt.Errorf("%w: source fence identity changed after started rollback operation", ErrMigrationRolloutProof)
	}
	fenceDigest, err := cm.MigrationFenceSHA256(fence)
	if err != nil || fenceDigest != operation.FenceSHA256 {
		return fmt.Errorf("%w: source fence digest changed after started rollback operation", ErrMigrationRolloutProof)
	}
	if fence.OperationToken == operation.Token {
		return fmt.Errorf("%w: Authority operation hold remains active", cm.ErrMigrationOperationHeld)
	}
	if fence.OperationToken != "" {
		return fmt.Errorf("%w: a different Authority operation hold is active", ErrMigrationRolloutProof)
	}
	if intent.HoldEnded {
		return nil
	}
	intent.HoldEnded = true
	if err := intent.validate(state); err != nil {
		return fmt.Errorf("%w: validate ended started rollback intent: %v", ErrMigrationRolloutState, err)
	}
	state.StartedRollbackIntent = &intent
	return writeMigrationRolloutState(r.cfg.StatePath, state)
}

// ObserveStartedRollbackOperationResult consumes the authenticated live End
// response. It records hold_ended only after the response proves that the
// exact token disappeared while the immutable fence digest remained equal.
func (r *MigrationRollout) ObserveStartedRollbackOperationResult(ctx context.Context, operation cm.MigrationOperation, result cm.MigrationAdminResult) error {
	_ = ctx
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	if err := cm.ValidateMigrationOperationEndResult(result, operation); err != nil {
		return fmt.Errorf("%w: validate live operation end response: %v", ErrMigrationRolloutProof, err)
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return err
	}
	if err := r.validateStateConfig(state); err != nil {
		return err
	}
	if state.StartedRollbackIntent == nil {
		return fmt.Errorf("%w: started rollback intent is missing", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	if operation.MigrationID != intent.MigrationID || operation.Token != intent.OperationToken || operation.FenceSHA256 != intent.OperationFenceSHA256 {
		return fmt.Errorf("%w: started rollback operation differs from durable intent", ErrMigrationRolloutState)
	}
	if !intent.HoldStarted {
		return fmt.Errorf("%w: started rollback operation was not bound", ErrMigrationRolloutState)
	}
	if intent.HoldEnded {
		return nil
	}
	intent.HoldEnded = true
	if err := intent.validate(state); err != nil {
		return fmt.Errorf("%w: validate ended started rollback intent: %v", ErrMigrationRolloutState, err)
	}
	state.StartedRollbackIntent = &intent
	return writeMigrationRolloutState(r.cfg.StatePath, state)
}
