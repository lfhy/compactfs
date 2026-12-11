package clusterruntime

// This file exposes the read-only operator preflight for a durable migration
// rollout. It deliberately does not run Stop, Fence, Start, Confirm, Rollback
// or write rollout state; it only revalidates the same configuration/state
// bindings and reports the next legal coordinator action.

import (
	"context"
	"fmt"

	"github.com/lfhy/compactfs/utils"
)

const (
	MigrationRolloutPreflightFormat  = "compactfs-migration-rollout-preflight"
	MigrationRolloutPreflightVersion = uint32(1)
)

// MigrationRolloutPreflight is a read-only operator view of a rollout. A
// missing state means the first Step has not established the durable
// migration identity; otherwise Status contains the exact state that the next
// action will revalidate. RollbackAllowed describes only the legacy offline
// zero-write rollback lane and never authorizes rollback of a target that
// started or served.
type MigrationRolloutPreflight struct {
	Status          *MigrationRolloutStatus `json:"status,omitempty"`
	Format          string                  `json:"format"`
	Phase           string                  `json:"phase,omitempty"`
	NextAction      string                  `json:"next_action"`
	RollbackReason  string                  `json:"rollback_reason,omitempty"`
	FormatVersion   uint32                  `json:"format_version"`
	StateExists     bool                    `json:"state_exists"`
	RollbackAllowed bool                    `json:"rollback_allowed"`
}

// Preflight acquires the same process-shared state lock used by Step and
// Rollback, but performs no durable write and invokes no external lifecycle
// command. A missing state still validates the prepared Authority/native
// bundle and source evidence needed before the first Step can establish an
// identity.
func (r *MigrationRollout) Preflight(ctx context.Context) (MigrationRolloutPreflight, error) {
	result := MigrationRolloutPreflight{
		Format: MigrationRolloutPreflightFormat, FormatVersion: MigrationRolloutPreflightVersion,
	}
	if err := r.validateManagedPaths(); err != nil {
		return result, err
	}
	release, err := utils.LockState(r.cfg.StatePath)
	if err != nil {
		return result, err
	}
	defer release()
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil {
		return result, err
	}
	if !exists {
		if err := r.rejectPreexistingInitializationTransition(); err != nil {
			return result, err
		}
		bundle, err := r.validateBundle()
		if err != nil {
			return result, err
		}
		if err := r.validateHashiCorpTargetSourceState(bundle.Authority); err != nil {
			return result, err
		}
		if err := r.validateHashiCorpSourceMembership(bundle.Authority); err != nil {
			return result, err
		}
		if _, _, err := r.validateHashiCorpSourceCapture(bundle.Authority, bundle.Native.MigrationID); err != nil {
			return result, err
		}
		if err := r.validateHashiCorpTargetRuntimePreflightForAuthority(bundle.Authority); err != nil {
			return result, err
		}
		if err := r.validateSourceQuorumPreflight(ctx, bundle.Authority); err != nil {
			return result, err
		}
		if r.cfg.HashiCorpInitializationTransition != nil {
			if _, _, _, _, err := loadMigrationInitializationTransitionSource(ctx, r.cfg); err != nil {
				return result, err
			}
		}
		result.NextAction = "step"
		result.RollbackReason = "rollout state is missing"
		return result, nil
	}
	if err := r.validateStateConfig(state); err != nil {
		return result, err
	}
	if err := r.validateInitializationTransitionStatus(ctx, state); err != nil {
		return result, err
	}
	switch state.Phase {
	case migrationRolloutPhaseReady, migrationRolloutPhaseStop, migrationRolloutPhaseFence:
		bundle, err := r.validateBundleForState(state)
		if err != nil {
			return result, err
		}
		if err := r.validateExternalCommandPreflight(bundle.Authority); err != nil {
			return result, err
		}
		if state.Phase == migrationRolloutPhaseReady {
			if err := r.validateSourceQuorumPreflight(ctx, bundle.Authority); err != nil {
				return result, err
			}
		}
	case migrationRolloutPhaseStart, migrationRolloutPhaseTarget:
		bundle, err := r.validateBundleForState(state)
		if err != nil {
			return result, err
		}
		if err := r.validateHashiCorpTargetRuntimePreflightForAuthority(bundle.Authority); err != nil {
			return result, err
		}
		if err := r.validateHashiCorpSourceMembership(bundle.Authority); err != nil {
			return result, err
		}
		if err := r.validateFenceEvidence(state, bundle.Authority.Source); err != nil {
			return result, err
		}
		if sourceRequiresDurableFence(bundle.Authority.Source.Engine) {
			if err := r.validateCurrentSourceFence(state, bundle.Authority.Source); err != nil {
				return result, err
			}
		}
	case migrationRolloutPhaseReleasePending, migrationRolloutPhaseServe, migrationRolloutPhaseRoll, migrationRolloutPhaseClosed:
		// These phases have already started a target (or completed rollback), so
		// the generic bundle validator is intentionally not treated as a new
		// offline cut. State configuration and any initialization details above
		// are still revalidated.
	default:
		return result, fmt.Errorf("%w: unsupported rollout phase %q", ErrMigrationRolloutState, state.Phase)
	}
	status := migrationRolloutStatusFromState(state)
	result.StateExists = true
	result.Phase = state.Phase
	result.Status = &status
	result.NextAction, err = migrationRolloutPreflightNextAction(state.Phase)
	if err != nil {
		return result, err
	}
	if state.Phase == migrationRolloutPhaseClosed || state.Phase == migrationRolloutPhaseServe {
		result.RollbackReason = "target lifecycle has advanced beyond the offline rollback lane"
		return result, nil
	}
	if state.StartedRollbackIntent != nil {
		result.RollbackReason = "started rollback requires its fenced executor"
		return result, nil
	}
	if err := r.validateServingHeldRollback(state); err != nil {
		result.RollbackReason = err.Error()
		return result, nil
	}
	result.RollbackAllowed = true
	return result, nil
}

func migrationRolloutPreflightNextAction(phase string) (string, error) {
	switch phase {
	case migrationRolloutPhaseReady, migrationRolloutPhaseStop, migrationRolloutPhaseFence,
		migrationRolloutPhaseStart, migrationRolloutPhaseTarget, migrationRolloutPhaseReleasePending:
		return "step", nil
	case migrationRolloutPhaseRoll:
		return "rollback", nil
	case migrationRolloutPhaseServe, migrationRolloutPhaseClosed:
		return "none", nil
	default:
		return "", fmt.Errorf("%w: unsupported rollout phase %q", ErrMigrationRolloutState, phase)
	}
}

func migrationRolloutStatusFromState(state migrationRolloutState) MigrationRolloutStatus {
	return MigrationRolloutStatus{
		HashiCorpInitializationTransition: state.HashiCorpInitializationTransition,
		AuthorityService:                  state.AuthorityService,
		MigrationID:                       state.MigrationID, Phase: state.Phase,
		AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID,
		HashiCorpTargetID: state.HashiCorpTargetID, HashiCorpTargetDigest: state.HashiCorpTargetDigest,
		HashiCorpSourceDigest:                    state.HashiCorpSourceDigest,
		HashiCorpSourceCaptureSHA256:             state.HashiCorpSourceCaptureSHA256,
		HashiCorpPreStartPlanPath:                state.HashiCorpPreStartPlanPath,
		HashiCorpPreStartCheckpointPath:          state.HashiCorpPreStartCheckpointPath,
		HashiCorpPreStartPlanSHA256:              state.HashiCorpPreStartPlanSHA256,
		HashiCorpMaterializationCheckpointPath:   state.HashiCorpMaterializationCheckpointPath,
		HashiCorpMaterializationCheckpointSHA256: state.HashiCorpMaterializationCheckpointSHA256,
		HashiCorpTargetTransferStarted:           state.HashiCorpTargetTransferStarted,
		HashiCorpConversionReceiptRequired:       state.HashiCorpConversionReceiptRequired,
		HashiCorpConversionReceiptSHA256:         state.HashiCorpConversionReceiptSHA256,
		HashiCorpFirstStartBundleSHA256:          state.HashiCorpFirstStartBundleSHA256,
		HashiCorpFirstStartSeedSHA256:            state.HashiCorpFirstStartSeedSHA256,
		HashiCorpFirstStartServingHold:           state.HashiCorpFirstStartServingHold,
		HashiCorpFirstStartServingHistory:        state.HashiCorpFirstStartServingHistory,
		HashiCorpAuthorityDestinationSHA256:      state.HashiCorpAuthorityDestinationSHA256,
		HashiCorpAuthorityQuarantineSHA256:       state.HashiCorpAuthorityQuarantineSHA256,
		HashiCorpTargetRuntimeConfigSHA256:       state.HashiCorpTargetRuntimeConfigSHA256,
		HashiCorpTargetRuntimeConfigsRequired:    state.HashiCorpTargetRuntimeConfigsRequired,
		HashiCorpTargetProductionPreflight:       state.HashiCorpTargetProductionPreflight,
		StartAttempted:                           state.StartAttempted,
		RollbackOriginPhase:                      state.RollbackOriginPhase,
		StartedRollbackIntent:                    cloneStartedRollbackIntent(state.StartedRollbackIntent),
		Destination:                              state.Destination, ProofSHA256: state.ProofSHA256, UpdatedAt: state.UpdatedAt,
	}
}
