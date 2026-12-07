package clusterruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

// StartedRollbackOwnerProofConfig supplies the explicit inputs needed to turn
// an authenticated operation-proof response into the owner proof envelope.
// EvidencePath is independent durable evidence; the helper never hashes a
// status response or a process exit code as owner proof.
type StartedRollbackOwnerProofConfig struct {
	Rollout          *MigrationRollout
	EvidencePath     string
	AuthorityService string
	OwnerIdentity    string
	OwnerIncarnation string
	Result           cm.MigrationAdminResult
}

// PrepareStartedRollbackOwnerProof validates one live operation-proof result,
// retains its callback-scoped evidence with no-replace semantics, and returns
// the strict owner envelope consumed by the started-rollback executor. A
// retry must provide byte-identical evidence for the same path; drift fails
// closed. This function does not publish rollout state, stop targets, or End.
func PrepareStartedRollbackOwnerProof(ctx context.Context, cfg StartedRollbackOwnerProofConfig) (MigrationStartedRollbackProof, error) {
	var zero MigrationStartedRollbackProof
	if ctx == nil {
		return zero, fmt.Errorf("%w: owner proof context is nil", ErrMigrationRolloutState)
	}
	if cfg.Rollout == nil {
		return zero, fmt.Errorf("%w: owner proof rollout is nil", ErrMigrationRolloutState)
	}
	if err := cfg.Rollout.validateManagedPaths(); err != nil {
		return zero, err
	}
	if err := validateMigrationRolloutPath("owner quiesce evidence", cfg.EvidencePath); err != nil {
		return zero, err
	}
	if cfg.AuthorityService != "meta" && cfg.AuthorityService != "auth" {
		return zero, fmt.Errorf("%w: owner proof Authority service must be meta or auth", ErrMigrationRolloutProof)
	}
	if strings.TrimSpace(cfg.OwnerIdentity) == "" || strings.TrimSpace(cfg.OwnerIncarnation) == "" {
		return zero, fmt.Errorf("%w: owner proof identity and incarnation are required", ErrMigrationRolloutProof)
	}
	trimmed := bytes.TrimSpace(cfg.Result.QuiesceEvidence)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || int64(len(trimmed)) > migrationRolloutMaxBytes || !isValidMigrationEvidence(trimmed) {
		return zero, fmt.Errorf("%w: owner proof response lacks bounded canonical evidence", ErrMigrationRolloutProof)
	}

	release, err := utils.LockState(cfg.Rollout.cfg.StatePath)
	if err != nil {
		return zero, err
	}
	defer release()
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
	if state.StartedRollbackIntent == nil || !state.StartedRollbackIntent.HoldStarted || state.StartedRollbackIntent.HoldEnded {
		return zero, fmt.Errorf("%w: owner proof requires an active started rollback operation", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	operation := cm.MigrationOperation{MigrationID: intent.MigrationID, Token: intent.OperationToken, FenceSHA256: intent.OperationFenceSHA256}
	if err := cm.ValidateMigrationOperationProofResult(cfg.Result, operation); err != nil {
		return zero, fmt.Errorf("%w: validate live owner proof response: %v", ErrMigrationRolloutProof, err)
	}
	if cfg.Result.Fence == nil || cfg.Result.Fence.Source.NodeID != cfg.OwnerIdentity || cfg.Result.Fence.Source.Incarnation != cfg.OwnerIncarnation {
		return zero, fmt.Errorf("%w: owner proof identity does not match Authority fence source", ErrMigrationRolloutProof)
	}

	if err := retainStartedRollbackOwnerEvidence(ctx, cfg.EvidencePath, trimmed); err != nil {
		return zero, err
	}
	sum := sha256.Sum256(trimmed)
	proof := MigrationStartedRollbackProof{
		Format: startedRollbackProofFormat, FormatVersion: startedRollbackProofVersion, Kind: startedRollbackProofOwner,
		MigrationID: intent.MigrationID, AuthorityMigrationID: intent.AuthorityMigrationID, NativeMigrationID: intent.NativeMigrationID,
		Destination: intent.Destination, OperationToken: intent.OperationToken,
		SourceFenceSHA256: intent.SourceFenceSHA256, OperationFenceSHA256: intent.OperationFenceSHA256,
		Owner: &MigrationStartedRollbackOwner{
			AuthorityService: cfg.AuthorityService, OwnerIdentity: cfg.OwnerIdentity, OwnerIncarnation: cfg.OwnerIncarnation,
			Drained: true, AcceptedWrites: 0, Serving: false, QuiesceEvidenceSHA256: hex.EncodeToString(sum[:]),
		},
	}
	if err := validateMigrationStartedRollbackProofShape(proof); err != nil {
		return zero, err
	}
	return proof, nil
}

// RetainStartedRollbackOwnerProof publishes the canonical owner envelope at
// the explicit CLI path with no-replace semantics. A retry may observe only
// byte-identical proof bytes; replacing an existing envelope is rejected.
// The envelope is retained separately from callback evidence so the executor
// can reload the final owner proof after a process restart.
func RetainStartedRollbackOwnerProof(ctx context.Context, path string, proof MigrationStartedRollbackProof) error {
	if proof.Kind != startedRollbackProofOwner || proof.Owner == nil {
		return fmt.Errorf("%w: owner proof retention requires an owner proof", ErrMigrationRolloutProof)
	}
	return RetainStartedRollbackProof(ctx, path, proof)
}

// RetainStartedRollbackProof publishes any validated owner or target proof at
// an explicit path with no-replace semantics. A retry may observe only
// byte-identical proof bytes; replacing an existing envelope is rejected.
func RetainStartedRollbackProof(ctx context.Context, path string, proof MigrationStartedRollbackProof) error {
	if ctx == nil {
		return fmt.Errorf("%w: rollback proof context is nil", ErrMigrationRolloutState)
	}
	if err := validateMigrationRolloutPath("started rollback proof", path); err != nil {
		return fmt.Errorf("%w: %v", ErrMigrationRolloutProof, err)
	}
	raw, err := EncodeMigrationStartedRollbackProof(proof)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(path); err == nil {
		retained, readErr := readMigrationEvidenceFile(path)
		if readErr != nil {
			return fmt.Errorf("%w: read retained rollback proof: %v", ErrMigrationRolloutProof, readErr)
		}
		if !bytes.Equal(retained, raw) {
			return fmt.Errorf("%w: retained rollback proof changed", ErrMigrationRolloutProof)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: inspect rollback proof: %v", ErrMigrationRolloutProof, err)
	}
	if err := publishMigrationInitializationTransitionFile(ctx, path, raw, migrationRolloutMaxBytes); err != nil {
		return fmt.Errorf("%w: publish rollback proof: %v", ErrMigrationRolloutProof, err)
	}
	retained, err := readMigrationEvidenceFile(path)
	if err != nil {
		return fmt.Errorf("%w: read retained rollback proof: %v", ErrMigrationRolloutProof, err)
	}
	if !bytes.Equal(retained, raw) {
		return fmt.Errorf("%w: retained rollback proof differs", ErrMigrationRolloutProof)
	}
	return nil
}

// PersistStartedRollbackOwnerProofCheckpoint records the owner-drained stage
// after an authenticated proof has been retained. If no checkpoint exists it
// first publishes the prepared stage, then advances to owner_drained. Retries
// at owner_drained are byte/digest idempotent; a later target or quarantine
// stage is left untouched without requiring a live Authority Begin response.
// The helper never ends the Authority operation.
func (r *MigrationRollout) PersistStartedRollbackOwnerProofCheckpoint(ctx context.Context, path string, proof MigrationStartedRollbackProof, result cm.MigrationAdminResult) error {
	if ctx == nil {
		return fmt.Errorf("%w: owner checkpoint context is nil", ErrMigrationRolloutState)
	}
	if proof.Kind != startedRollbackProofOwner || proof.Owner == nil {
		return fmt.Errorf("%w: owner checkpoint requires an owner proof", ErrMigrationRolloutProof)
	}
	if err := validateMigrationStartedRollbackProofShape(proof); err != nil {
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
		return fmt.Errorf("%w: owner checkpoint requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	if proof.MigrationID != intent.MigrationID || proof.AuthorityMigrationID != intent.AuthorityMigrationID || proof.NativeMigrationID != intent.NativeMigrationID || proof.Destination != intent.Destination || proof.OperationToken != intent.OperationToken || proof.SourceFenceSHA256 != intent.SourceFenceSHA256 || proof.OperationFenceSHA256 != intent.OperationFenceSHA256 {
		return fmt.Errorf("%w: owner checkpoint proof differs from durable intent", ErrMigrationRolloutProof)
	}
	if state.AuthorityService != "" && proof.Owner.AuthorityService != state.AuthorityService {
		return fmt.Errorf("%w: owner checkpoint service differs from durable state", ErrMigrationRolloutProof)
	}
	checkpoint, loadErr := LoadMigrationStartedRollbackCheckpoint(path)
	if loadErr == nil {
		stage := startedRollbackCheckpointStageIndex(checkpoint.Stage)
		if err := validateStartedRollbackCheckpointBinding(state, checkpoint); err != nil {
			return err
		}
		if stage >= startedRollbackCheckpointStageIndex(startedRollbackStageTargetStopped) {
			return nil
		}
		if stage == startedRollbackCheckpointStageIndex(startedRollbackStageOwnerDrained) {
			digest, err := r.ValidateStartedRollbackProofResult(ctx, proof, result)
			if err != nil {
				return err
			}
			if checkpoint.ProofKind != startedRollbackProofOwner || checkpoint.ProofSHA256 != digest {
				return fmt.Errorf("%w: retained owner checkpoint proof differs", ErrMigrationRolloutProof)
			}
			return nil
		}
		if stage != startedRollbackCheckpointStageIndex(startedRollbackStagePrepared) {
			return fmt.Errorf("%w: owner checkpoint stage is not prepared", ErrMigrationRolloutState)
		}
	} else if !errors.Is(loadErr, os.ErrNotExist) {
		return loadErr
	}
	digest, err := r.ValidateStartedRollbackProofResult(ctx, proof, result)
	if err != nil {
		return err
	}
	if errors.Is(loadErr, os.ErrNotExist) {
		prepared := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStagePrepared, "", "")
		if err := r.AdvanceStartedRollbackCheckpointResult(ctx, path, prepared, result); err != nil {
			return err
		}
	}
	owner := makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageOwnerDrained, startedRollbackProofOwner, digest)
	return r.AdvanceStartedRollbackCheckpointResult(ctx, path, owner, result)
}

func isValidMigrationEvidence(raw []byte) bool {
	if len(raw) < 2 || raw[0] != '{' || raw[len(raw)-1] != '}' {
		return false
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return false
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(&value); err != nil {
		return false
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return false
	}
	canonical, err := json.Marshal(value)
	return err == nil && bytes.Equal(raw, canonical)
}

func retainStartedRollbackOwnerEvidence(ctx context.Context, path string, raw []byte) error {
	if _, err := os.Lstat(path); err == nil {
		existing, readErr := readMigrationEvidenceFile(path)
		if readErr != nil {
			return fmt.Errorf("%w: read retained owner evidence: %v", ErrMigrationRolloutProof, readErr)
		}
		if !bytes.Equal(existing, raw) {
			return fmt.Errorf("%w: retained owner evidence changed", ErrMigrationRolloutProof)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: inspect owner evidence: %v", ErrMigrationRolloutProof, err)
	}
	if err := publishMigrationInitializationTransitionFile(ctx, path, raw, migrationRolloutMaxBytes); err != nil {
		return fmt.Errorf("%w: publish owner evidence: %v", ErrMigrationRolloutProof, err)
	}
	existing, err := readMigrationEvidenceFile(path)
	if err != nil || !bytes.Equal(existing, raw) {
		if err == nil {
			err = errors.New("published owner evidence differs")
		}
		return fmt.Errorf("%w: verify owner evidence: %v", ErrMigrationRolloutProof, err)
	}
	return nil
}
