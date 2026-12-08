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

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// StartedRollbackArtifactPreparationConfig supplies the product-owned inputs
// needed to create the durable operation/intent hand-off. FenceSHA256 is the
// digest of the authenticated source cut captured by the caller; Begin must
// send the exact operation to Authority and return its authenticated result.
// No callback in this type infers owner drain or target lifecycle state.
type StartedRollbackArtifactPreparationConfig struct {
	Rollout                    *MigrationRollout
	OperationPath              string
	FenceSHA256                string
	TargetStateDigest          string
	AuthorityDestinationSHA256 string
	AuthorityQuarantineSHA256  string
	Begin                      func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
}

// PrepareStartedRollbackArtifactsFromAuthority derives the immutable
// started-rollback digests from the current durable rollout and binds them to
// one authenticated Authority fence. It is the product-owned preparation
// entrypoint used before the executor: it loads the manifest-bound rollback
// inventory, reads the live fence without reopening the Authority store, and
// then delegates canonical operation publication and Begin response-loss
// retry to PrepareStartedRollbackArtifacts.
func (r *MigrationRollout) PrepareStartedRollbackArtifactsFromAuthority(ctx context.Context, operationPath string, authority MigrationAuthorityOperationRPC) (cm.MigrationOperation, error) {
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
	target, err := cm.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return zero, fmt.Errorf("%w: load HashiCorp target manifest for started rollback preparation: %v", ErrMigrationRolloutState, err)
	}
	if target.MigrationID != state.HashiCorpTargetID || target.TargetDigest != state.HashiCorpTargetDigest {
		return zero, fmt.Errorf("%w: HashiCorp target manifest differs from rollout state", ErrMigrationRolloutState)
	}
	inventory, inventoryPath, err := r.startedRollbackBaselineInventory(target)
	if err != nil {
		return zero, fmt.Errorf("%w: load HashiCorp rollback inventory for started rollback preparation: %v", ErrMigrationRolloutState, err)
	}
	targetStateDigest, err := cm.HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil {
		return zero, fmt.Errorf("%w: hash HashiCorp rollback inventory %q for started rollback preparation: %v", ErrMigrationRolloutState, inventoryPath, err)
	}
	status, err := authority.Status(ctx)
	if err != nil {
		return zero, fmt.Errorf("%w: read live Authority fence for started rollback preparation: %v", ErrMigrationRollout, err)
	}
	if status.Fence == nil {
		return zero, fmt.Errorf("%w: live Authority status lacks migration fence", ErrMigrationRolloutProof)
	}
	fence := *status.Fence
	if fence.MigrationID != state.MigrationID || fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination {
		return zero, fmt.Errorf("%w: live Authority fence identity differs from rollout state", ErrMigrationRolloutProof)
	}
	fenceSHA256, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		return zero, fmt.Errorf("%w: digest live Authority fence for started rollback preparation: %v", ErrMigrationRolloutProof, err)
	}
	if state.HashiCorpAuthorityDestinationSHA256 == "" || state.HashiCorpAuthorityQuarantineSHA256 == "" {
		return zero, fmt.Errorf("%w: rollout state lacks Authority destination or quarantine digest", ErrMigrationRolloutState)
	}
	return PrepareStartedRollbackArtifacts(ctx, StartedRollbackArtifactPreparationConfig{
		Rollout: r, OperationPath: operationPath, FenceSHA256: fenceSHA256,
		TargetStateDigest:          targetStateDigest,
		AuthorityDestinationSHA256: state.HashiCorpAuthorityDestinationSHA256,
		AuthorityQuarantineSHA256:  state.HashiCorpAuthorityQuarantineSHA256,
		Begin: func(beginCtx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			return authority.Begin(beginCtx, operation)
		},
	})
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
	if cfg.Begin == nil {
		return zero, fmt.Errorf("%w: started rollback artifact Begin callback is required", ErrMigrationRolloutState)
	}
	if err := cfg.Rollout.validateManagedPaths(); err != nil {
		return zero, err
	}
	if err := validateMigrationRolloutPath("started rollback operation artifact", cfg.OperationPath); err != nil {
		return zero, err
	}
	for label, digest := range map[string]string{
		"source fence": cfg.FenceSHA256, "target state": cfg.TargetStateDigest,
		"Authority destination": cfg.AuthorityDestinationSHA256, "Authority quarantine": cfg.AuthorityQuarantineSHA256,
	} {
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
		operation = cm.MigrationOperation{MigrationID: state.MigrationID, Token: token, FenceSHA256: cfg.FenceSHA256}
		if err := publishStartedRollbackOperationArtifact(ctx, cfg.OperationPath, operation); err != nil {
			return zero, err
		}
	} else {
		return zero, statErr
	}
	if operation.MigrationID != state.MigrationID || operation.FenceSHA256 != cfg.FenceSHA256 {
		return zero, fmt.Errorf("%w: operation artifact differs from current rollout fence", ErrMigrationRolloutProof)
	}
	result, err := cfg.Begin(ctx, operation)
	if err != nil {
		return operation, err
	}
	intent := MigrationStartedRollbackIntent{
		Format: startedRollbackIntentFormat, ProtocolVersion: startedRollbackIntentVersion,
		OriginPhase: state.Phase, MigrationID: state.MigrationID,
		AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID,
		Destination: state.Destination, SourceFenceSHA256: cfg.FenceSHA256,
		OperationToken: operation.Token, OperationFenceSHA256: cfg.FenceSHA256,
		TargetStateDigest: cfg.TargetStateDigest, AuthorityDestinationSHA256: cfg.AuthorityDestinationSHA256,
		AuthorityQuarantineSHA256: cfg.AuthorityQuarantineSHA256,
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
		if existing.MigrationID != operation.MigrationID || existing.OperationToken != operation.Token || existing.OperationFenceSHA256 != operation.FenceSHA256 || existing.SourceFenceSHA256 != cfg.FenceSHA256 || existing.TargetStateDigest != cfg.TargetStateDigest || existing.AuthorityDestinationSHA256 != cfg.AuthorityDestinationSHA256 || existing.AuthorityQuarantineSHA256 != cfg.AuthorityQuarantineSHA256 {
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
