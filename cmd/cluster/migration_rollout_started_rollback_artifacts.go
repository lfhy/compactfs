package clusterruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// StartedRollbackArtifactPreparationConfig supplies the product-owned inputs
// needed to create the durable operation/intent hand-off. FenceSHA256 is the
// digest of an already installed authenticated source cut; when FenceBegin is
// supplied the serving owner barrier installs the fence at its post-drain cut
// instead, so FenceSHA256 may be empty on the first attempt. Begin must send
// the exact operation to Authority and return its authenticated result. No
// callback in this type infers owner drain or target lifecycle state.
type StartedRollbackArtifactPreparationConfig struct {
	Rollout                    *MigrationRollout
	OperationPath              string
	FenceSHA256                string
	TargetStateDigest          string
	TargetStableStateDigest    string
	AuthorityDestinationSHA256 string
	AuthorityQuarantineSHA256  string
	Begin                      func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
	// FenceTemplate is the target-owned fence identity without a source cut.
	// FenceBegin installs it at the serving cut and begins the token in one
	// owner barrier. End releases the exact hold if the local operation
	// artifact cannot be published, so a retry cannot strand a token.
	FenceTemplate cm.MigrationFence
	FenceBegin    func(context.Context, cm.MigrationFence, string) (cm.MigrationAdminResult, error)
	End           func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
	// Optional owner proof retention. When OwnerProofPath is set, the begin
	// response must carry callback-scoped evidence and the helper persists the
	// owner proof plus its owner_drained checkpoint before returning. All
	// owner fields are required together.
	OwnerProofPath        string
	OwnerEvidencePath     string
	OwnerIdentity         string
	OwnerIncarnation      string
	OwnerAuthorityService string
	OwnerCheckpointPath   string
}

// StartedRollbackAuthorityPreparationOptions carries optional owner-proof
// retention for the combined fence+begin preparation. An empty struct keeps
// the legacy behavior where the owner proof is produced by its own action.
type StartedRollbackAuthorityPreparationOptions struct {
	OwnerProofPath        string
	OwnerEvidencePath     string
	OwnerIdentity         string
	OwnerIncarnation      string
	OwnerAuthorityService string
	OwnerCheckpointPath   string
}

// PrepareStartedRollbackArtifactsFromAuthority derives the immutable
// started-rollback digests from the current durable rollout and binds them to
// one authenticated Authority fence. It is the product-owned preparation
// entrypoint used before the executor: it loads the manifest-bound rollback
// inventory, reads the live fence without reopening the Authority store, and
// then delegates canonical operation publication and Begin response-loss
// retry to PrepareStartedRollbackArtifacts.
func (r *MigrationRollout) PrepareStartedRollbackArtifactsFromAuthority(ctx context.Context, operationPath string, authority MigrationAuthorityOperationRPC) (cm.MigrationOperation, error) {
	return r.PrepareStartedRollbackArtifactsFromAuthorityOptions(ctx, operationPath, authority, StartedRollbackAuthorityPreparationOptions{})
}

// PrepareStartedRollbackArtifactsFromAuthorityOptions is the owner-proof form
// of the preparation entrypoint. When options request owner retention, the
// serving barrier's begin response must carry its evidence and the helper
// publishes the owner proof and owner_drained checkpoint in this step.
func (r *MigrationRollout) PrepareStartedRollbackArtifactsFromAuthorityOptions(ctx context.Context, operationPath string, authority MigrationAuthorityOperationRPC, options StartedRollbackAuthorityPreparationOptions) (cm.MigrationOperation, error) {
	var zero cm.MigrationOperation
	if ctx == nil {
		return zero, fmt.Errorf("%w: started rollback Authority preparation context is nil", ErrMigrationRolloutState)
	}
	if r == nil {
		return zero, fmt.Errorf("%w: started rollback Authority preparation rollout is nil", ErrMigrationRolloutState)
	}
	if r.cfg.Destination.Engine != cm.EngineHashiCorpRaft {
		return zero, fmt.Errorf("%w: started rollback Authority preparation requires HashiCorp destination", ErrMigrationRolloutState)
	}
	if err := r.validateManagedPaths(); err != nil {
		return zero, err
	}
	state, exists, err := readMigrationRolloutState(r.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return zero, err
	}
	if err := r.validateStateConfig(state); err != nil {
		return zero, err
	}
	if !state.StartAttempted || (state.Phase != migrationRolloutPhaseTarget && state.Phase != migrationRolloutPhaseReleasePending && state.Phase != migrationRolloutPhaseServe) {
		return zero, fmt.Errorf("%w: started rollback Authority preparation requires target, release_pending or serving state", ErrMigrationRolloutState)
	}
	binding, err := r.startedRollbackTarget()
	if err != nil {
		return zero, err
	}
	target := binding.Target
	if target.MigrationID != state.HashiCorpTargetID || !cm.HashiCorpTargetMatchesDurableIdentity(target, state.HashiCorpTargetID, state.HashiCorpTargetDigest) {
		return zero, fmt.Errorf("%w: HashiCorp target manifest differs from rollout state", ErrMigrationRolloutState)
	}
	// The owner-drain prepare installs the migration fence and begins the
	// exact operation. Validate the product runtime identities of every
	// effective target member before that side effect, including plan-added
	// voters that are absent from the immutable migration-time manifest.
	if err := r.validateHashiCorpTargetRuntimePreflightWithDestinations(target, binding.Destinations); err != nil {
		return zero, err
	}
	inventory, inventoryPath, err := r.startedRollbackBaselineInventoryForBinding(binding)
	if err != nil {
		return zero, fmt.Errorf("%w: load HashiCorp rollback inventory for started rollback preparation: %v", ErrMigrationRolloutState, err)
	}
	targetStateDigest, err := cm.HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil {
		return zero, fmt.Errorf("%w: hash HashiCorp rollback inventory %q for started rollback preparation: %v", ErrMigrationRolloutState, inventoryPath, err)
	}
	targetStableStateDigest, err := cm.HashiCorpTargetStateStableSHA256(target, inventory)
	if err != nil {
		return zero, fmt.Errorf("%w: hash HashiCorp rollback stable projection %q for started rollback preparation: %v", ErrMigrationRolloutState, inventoryPath, err)
	}
	authorityDestinationSHA256 := state.HashiCorpAuthorityDestinationSHA256
	authorityQuarantineSHA256 := state.HashiCorpAuthorityQuarantineSHA256
	if binding.Plan != nil {
		// The immutable state map covers only the three migrated members.
		// The plan-bound rollback maps cover the effective live set, so the
		// operation intent must bind those exact widened maps. The target
		// proof built from the same plan repeats these digests and cannot be
		// replayed against a different member set.
		authorityDestinationSHA256, err = hashicorpAuthorityDestinationDirectoriesDigest(binding.Destinations)
		if err != nil {
			return zero, fmt.Errorf("%w: hash started rollback destination map: %v", ErrMigrationRolloutState, err)
		}
		authorityQuarantineSHA256, err = hashicorpAuthorityDestinationDirectoriesDigest(binding.Quarantines)
		if err != nil {
			return zero, fmt.Errorf("%w: hash started rollback quarantine map: %v", ErrMigrationRolloutState, err)
		}
	}
	status, err := authority.Status(ctx)
	if err != nil {
		return zero, fmt.Errorf("%w: read live Authority status for started rollback preparation: %v", ErrMigrationRollout, err)
	}
	template := cm.NewMigrationFenceTemplate(state.MigrationID, state.AuthorityMigrationID, state.NativeMigrationID, state.Destination)
	var fenceSHA256 string
	if status.Fence != nil {
		if !cm.MigrationFenceIdentityEqual(*status.Fence, template) {
			return zero, fmt.Errorf("%w: live Authority fence identity differs from rollout state", ErrMigrationRolloutProof)
		}
		fenceSHA256, err = cm.MigrationFenceSHA256(*status.Fence)
		if err != nil {
			return zero, fmt.Errorf("%w: digest live Authority fence for started rollback preparation: %v", ErrMigrationRolloutProof, err)
		}
	}
	if state.HashiCorpAuthorityDestinationSHA256 == "" || state.HashiCorpAuthorityQuarantineSHA256 == "" {
		return zero, fmt.Errorf("%w: rollout state lacks Authority destination or quarantine digest", ErrMigrationRolloutState)
	}
	return PrepareStartedRollbackArtifacts(ctx, StartedRollbackArtifactPreparationConfig{
		Rollout: r, OperationPath: operationPath, FenceSHA256: fenceSHA256,
		TargetStateDigest:          targetStateDigest,
		TargetStableStateDigest:    targetStableStateDigest,
		AuthorityDestinationSHA256: authorityDestinationSHA256,
		AuthorityQuarantineSHA256:  authorityQuarantineSHA256,
		FenceTemplate:              template,
		FenceBegin:                 authority.BeginWithFence,
		End:                        authority.End,
		OwnerProofPath:             options.OwnerProofPath,
		OwnerEvidencePath:          options.OwnerEvidencePath,
		OwnerIdentity:              options.OwnerIdentity,
		OwnerIncarnation:           options.OwnerIncarnation,
		OwnerAuthorityService:      options.OwnerAuthorityService,
		OwnerCheckpointPath:        options.OwnerCheckpointPath,
		Begin: func(beginCtx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			return authority.Begin(beginCtx, operation)
		},
	})
}

// startedRollbackBaselineInventoryForBinding selects the target state baseline
// for the exact effective rollback target. A plan-widened target cannot reuse
// the migration-time completed inventory because that file is bound to the
// immutable static member set and has no record for a plan-added joiner.
// Instead, the prepare boundary takes a read-only inventory of the live
// effective state directories; its digest is then durably bound into the
// operation intent. The stopped-target proof still has to reproduce the same
// stable projection from the actual stopped roots.
func (r *MigrationRollout) startedRollbackBaselineInventoryForBinding(binding startedRollbackTargetBinding) (cm.HashiCorpTargetStateInventory, string, error) {
	if binding.Plan == nil {
		return r.startedRollbackBaselineInventory(binding.Target)
	}
	if _, err := os.Lstat(r.cfg.HashiCorpTargetRollbackInventoryPath); err == nil {
		inventory, loadErr := cm.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetRollbackInventoryPath, binding.Target)
		return inventory, r.cfg.HashiCorpTargetRollbackInventoryPath, loadErr
	} else if !errors.Is(err, os.ErrNotExist) {
		return cm.HashiCorpTargetStateInventory{}, "", err
	}
	inventory, err := cm.InspectHashiCorpTargetState(binding.Target, binding.States, time.Now().UTC())
	if err != nil {
		return cm.HashiCorpTargetStateInventory{}, "", fmt.Errorf("inspect live effective target state: %w", err)
	}
	return inventory, "live effective target state", nil
}

// startedRollbackBaselineInventory selects the target state baseline that the
// intent binds. A rollback inventory written by an earlier opened-root rollback
// takes precedence; otherwise the completed pre-start target inventory is the
// baseline. The digest excludes CreatedAt, so the same member set yields the
// same digest a later stopped-target completion computes.
func (r *MigrationRollout) startedRollbackBaselineInventory(target cm.HashiCorpTargetManifest) (cm.HashiCorpTargetStateInventory, string, error) {
	var zero cm.HashiCorpTargetStateInventory
	if _, err := os.Lstat(r.cfg.HashiCorpTargetRollbackInventoryPath); err == nil {
		inventory, loadErr := cm.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetRollbackInventoryPath, target)
		return inventory, r.cfg.HashiCorpTargetRollbackInventoryPath, loadErr
	} else if !errors.Is(err, os.ErrNotExist) {
		return zero, "", err
	}
	inventory, err := cm.LoadHashiCorpTargetStateInventory(r.cfg.HashiCorpTargetInventoryPath, target)
	if err != nil {
		return zero, "", fmt.Errorf("neither a rollback inventory nor the completed target inventory is usable: %w", err)
	}
	return inventory, r.cfg.HashiCorpTargetInventoryPath, nil
}

// PrepareStartedRollbackArtifacts publishes one canonical operation artifact,
// begins the exact durable Authority hold, and binds the authenticated result
// into rollout state. If Begin loses its response, the operation artifact is
// retained and a retry reuses the same token. A successful Begin followed by a
// local state error leaves the hold for explicit recovery; it is never silently
// ended by this helper.
func PrepareStartedRollbackArtifacts(ctx context.Context, cfg StartedRollbackArtifactPreparationConfig) (cm.MigrationOperation, error) {
	var zero cm.MigrationOperation
	if ctx == nil {
		return zero, fmt.Errorf("%w: started rollback artifact context is nil", ErrMigrationRolloutState)
	}
	if cfg.Rollout == nil {
		return zero, fmt.Errorf("%w: started rollback artifact rollout is nil", ErrMigrationRolloutState)
	}
	if cfg.Begin == nil && cfg.FenceBegin == nil {
		return zero, fmt.Errorf("%w: started rollback artifact Begin or FenceBegin callback is required", ErrMigrationRolloutState)
	}
	useFenceBegin := cfg.FenceBegin != nil
	if useFenceBegin {
		if cfg.End == nil {
			return zero, fmt.Errorf("%w: started rollback fence begin requires an End callback to release a failed publication", ErrMigrationRolloutState)
		}
		if err := cm.ValidateMigrationFenceTemplate(cfg.FenceTemplate); err != nil {
			return zero, err
		}
	}
	ownerProof := strings.TrimSpace(cfg.OwnerProofPath) != ""
	if ownerProof {
		for _, item := range []struct{ name, value string }{
			{"started rollback owner evidence", cfg.OwnerEvidencePath},
			{"started rollback owner identity", cfg.OwnerIdentity},
			{"started rollback owner incarnation", cfg.OwnerIncarnation},
			{"started rollback owner Authority service", cfg.OwnerAuthorityService},
			{"started rollback owner checkpoint", cfg.OwnerCheckpointPath},
		} {
			if strings.TrimSpace(item.value) == "" {
				return zero, fmt.Errorf("%w: owner proof retention requires %s", ErrMigrationRolloutState, item.name)
			}
		}
		if cfg.OwnerAuthorityService != "meta" && cfg.OwnerAuthorityService != "auth" {
			return zero, fmt.Errorf("%w: owner proof Authority service must be meta or auth", ErrMigrationRolloutState)
		}
	}
	if err := cfg.Rollout.validateManagedPaths(); err != nil {
		return zero, err
	}
	if err := validateMigrationRolloutPath("started rollback operation artifact", cfg.OperationPath); err != nil {
		return zero, err
	}
	digests := map[string]string{
		"target state":          cfg.TargetStateDigest,
		"target stable state":   cfg.TargetStableStateDigest,
		"Authority destination": cfg.AuthorityDestinationSHA256, "Authority quarantine": cfg.AuthorityQuarantineSHA256,
	}
	if !useFenceBegin {
		digests["source fence"] = cfg.FenceSHA256
	}
	for label, digest := range digests {
		if err := validateSHA256Digest("started rollback "+label, digest); err != nil {
			return zero, err
		}
	}
	state, exists, err := readMigrationRolloutState(cfg.Rollout.cfg.StatePath)
	if err != nil || !exists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return zero, err
	}
	if err := cfg.Rollout.validateStateConfig(state); err != nil {
		return zero, err
	}
	if !state.StartAttempted || (!startedRollbackOriginPhaseValid(state.Phase) && state.Phase != migrationRolloutPhaseRoll) {
		return zero, fmt.Errorf("%w: started rollback artifact requires target, release_pending or serving state", ErrMigrationRolloutState)
	}
	var operation cm.MigrationOperation
	first := false
	if _, statErr := os.Lstat(cfg.OperationPath); statErr == nil {
		operation, err = loadStartedRollbackOperationArtifact(cfg.OperationPath)
		if err != nil {
			return zero, err
		}
	} else if errors.Is(statErr, os.ErrNotExist) {
		token, tokenErr := cm.NewMigrationOperationToken()
		if tokenErr != nil {
			return zero, tokenErr
		}
		operation = cm.MigrationOperation{MigrationID: state.MigrationID, Token: token}
		if !useFenceBegin {
			operation.FenceSHA256 = cfg.FenceSHA256
		}
		first = true
	} else {
		return zero, statErr
	}
	if operation.MigrationID != state.MigrationID {
		return zero, fmt.Errorf("%w: operation artifact names a different migration", ErrMigrationRolloutProof)
	}
	if useFenceBegin {
		if cfg.FenceTemplate.MigrationID != state.MigrationID {
			return zero, fmt.Errorf("%w: started rollback fence template differs from rollout state", ErrMigrationRolloutProof)
		}
	} else if operation.FenceSHA256 != cfg.FenceSHA256 {
		return zero, fmt.Errorf("%w: operation artifact differs from current rollout fence", ErrMigrationRolloutProof)
	}
	var result cm.MigrationAdminResult
	if useFenceBegin {
		result, err = cfg.FenceBegin(ctx, cfg.FenceTemplate, operation.Token)
		if err != nil {
			return operation, err
		}
		if result.Fence == nil {
			return operation, fmt.Errorf("%w: started rollback fence begin response lacks the installed fence", ErrMigrationRolloutProof)
		}
		digest, digestErr := cm.MigrationFenceSHA256(*result.Fence)
		if digestErr != nil {
			return operation, fmt.Errorf("%w: digest started rollback fence begin response: %v", ErrMigrationRolloutProof, digestErr)
		}
		if first {
			operation.FenceSHA256 = digest
			if publishErr := publishStartedRollbackOperationArtifact(ctx, cfg.OperationPath, operation); publishErr != nil {
				// The hold is already durable. Release exactly it so a retry
				// can begin a fresh token instead of stranding an unknown one.
				held := operation
				endResult, endErr := cfg.End(ctx, held)
				if endErr == nil {
					if validateErr := cm.ValidateMigrationOperationEndResult(endResult, held); validateErr != nil {
						endErr = fmt.Errorf("validate started rollback hold release: %w", validateErr)
					}
				}
				if endErr != nil {
					return operation, errors.Join(publishErr, fmt.Errorf("%w: release started rollback hold %s: %v", ErrMigrationRollout, held.Token, endErr))
				}
				return zero, publishErr
			}
		} else if operation.FenceSHA256 != digest {
			return operation, fmt.Errorf("%w: operation artifact fence digest differs from the installed fence", ErrMigrationRolloutProof)
		}
	} else {
		if first {
			if err := publishStartedRollbackOperationArtifact(ctx, cfg.OperationPath, operation); err != nil {
				return zero, err
			}
		}
		result, err = cfg.Begin(ctx, operation)
		if err != nil {
			return operation, err
		}
	}
	intent := MigrationStartedRollbackIntent{
		Format: startedRollbackIntentFormat, ProtocolVersion: startedRollbackIntentVersion,
		OriginPhase: state.Phase, MigrationID: state.MigrationID,
		AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID,
		Destination: state.Destination, SourceFenceSHA256: operation.FenceSHA256,
		OperationToken: operation.Token, OperationFenceSHA256: operation.FenceSHA256,
		TargetStateDigest: cfg.TargetStateDigest, TargetStableStateDigest: cfg.TargetStableStateDigest,
		AuthorityDestinationSHA256: cfg.AuthorityDestinationSHA256,
		AuthorityQuarantineSHA256:  cfg.AuthorityQuarantineSHA256,
	}
	current, currentExists, err := readMigrationRolloutState(cfg.Rollout.cfg.StatePath)
	if err != nil || !currentExists {
		if err == nil {
			err = ErrMigrationRolloutState
		}
		return operation, err
	}
	if current.StartedRollbackIntent != nil {
		existing := *current.StartedRollbackIntent
		if existing.MigrationID != operation.MigrationID || existing.OperationToken != operation.Token || existing.OperationFenceSHA256 != operation.FenceSHA256 || existing.SourceFenceSHA256 != operation.FenceSHA256 || existing.TargetStateDigest != cfg.TargetStateDigest || existing.TargetStableStateDigest != cfg.TargetStableStateDigest || existing.AuthorityDestinationSHA256 != cfg.AuthorityDestinationSHA256 || existing.AuthorityQuarantineSHA256 != cfg.AuthorityQuarantineSHA256 {
			return operation, fmt.Errorf("%w: existing started rollback intent differs from artifact inputs", ErrMigrationRolloutProof)
		}
		intent = existing
	}
	if err := cfg.Rollout.PrepareStartedRollbackIntentResult(ctx, intent, result); err != nil {
		return operation, err
	}
	if err := cfg.Rollout.BindStartedRollbackOperationResult(ctx, result); err != nil {
		return operation, err
	}
	if ownerProof {
		proof, proofErr := PrepareStartedRollbackOwnerProof(ctx, StartedRollbackOwnerProofConfig{
			Rollout: cfg.Rollout, EvidencePath: cfg.OwnerEvidencePath,
			AuthorityService: cfg.OwnerAuthorityService,
			OwnerIdentity:    cfg.OwnerIdentity, OwnerIncarnation: cfg.OwnerIncarnation,
			Result: result,
		})
		if proofErr != nil {
			return operation, fmt.Errorf("%w: prepare started rollback owner proof: %v", ErrMigrationRolloutProof, proofErr)
		}
		// Publish the owner envelope before the checkpoint that binds its
		// digest. A crash in between leaves a proof without an owner_drained
		// checkpoint, which recovery rejects instead of accepting a checkpoint
		// whose proof was never durable.
		if err := RetainStartedRollbackOwnerProof(ctx, cfg.OwnerProofPath, proof); err != nil {
			return operation, fmt.Errorf("%w: retain started rollback owner proof: %v", ErrMigrationRolloutProof, err)
		}
		if err := cfg.Rollout.PersistStartedRollbackOwnerProofCheckpoint(ctx, cfg.OwnerCheckpointPath, proof, result); err != nil {
			return operation, err
		}
	}
	return operation, nil
}

func loadStartedRollbackOperationArtifact(path string) (cm.MigrationOperation, error) {
	var operation cm.MigrationOperation
	if err := validateMigrationRolloutPath("started rollback operation artifact", path); err != nil {
		return operation, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return operation, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&operation); err != nil {
		return operation, fmt.Errorf("%w: decode started rollback operation artifact: %v", ErrMigrationRolloutProof, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return operation, fmt.Errorf("%w: started rollback operation artifact has trailing data", ErrMigrationRolloutProof)
	}
	canonical, err := json.Marshal(operation)
	if err != nil || !bytes.Equal(raw, canonical) {
		return operation, fmt.Errorf("%w: started rollback operation artifact is not canonical JSON", ErrMigrationRolloutProof)
	}
	if operation.MigrationID == "" || strings.TrimSpace(operation.Token) == "" {
		return operation, fmt.Errorf("%w: started rollback operation artifact is incomplete", ErrMigrationRolloutProof)
	}
	if err := validateStartedRollbackToken(operation.Token); err != nil {
		return operation, err
	}
	if err := validateSHA256Digest("operation fence", operation.FenceSHA256); err != nil {
		return operation, err
	}
	return operation, nil
}

func publishStartedRollbackOperationArtifact(ctx context.Context, path string, operation cm.MigrationOperation) error {
	raw, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	if err := publishMigrationInitializationTransitionFile(ctx, path, raw, 16<<10); err != nil {
		return fmt.Errorf("%w: publish started rollback operation artifact: %v", ErrMigrationRolloutState, err)
	}
	loaded, err := loadStartedRollbackOperationArtifact(path)
	if err != nil {
		return err
	}
	if loaded != operation {
		return fmt.Errorf("%w: published started rollback operation artifact differs", ErrMigrationRolloutProof)
	}
	return nil
}
