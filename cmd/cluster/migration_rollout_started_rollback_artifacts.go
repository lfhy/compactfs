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
