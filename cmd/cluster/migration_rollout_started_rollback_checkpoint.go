package clusterruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

const (
	startedRollbackCheckpointFormat   = "compactfs-migration-started-rollback-checkpoint"
	startedRollbackCheckpointVersion  = uint32(1)
	startedRollbackStagePrepared      = "prepared"
	startedRollbackStageOwnerDrained  = "owner_drained"
	startedRollbackStageTargetStopped = "target_stopped"
	startedRollbackStageQuarantine    = "quarantine_partial"
	startedRollbackStageHoldEnded     = "hold_ended"
	startedRollbackStageClosed        = "closed"
)

var startedRollbackCheckpointStages = [...]string{
	startedRollbackStagePrepared,
	startedRollbackStageOwnerDrained,
	startedRollbackStageTargetStopped,
	startedRollbackStageQuarantine,
	startedRollbackStageHoldEnded,
	startedRollbackStageClosed,
}

// MigrationStartedRollbackCheckpoint is an immutable-identity, replaceable
// sidecar for the started rollback executor. It deliberately lives outside
// rollout state so old state readers keep their existing format boundary.
// CompletedMemberIDs may grow only while quarantine_partial is active.
type MigrationStartedRollbackCheckpoint struct {
	Format               string             `json:"format"`
	FormatVersion        uint32             `json:"format_version"`
	Stage                string             `json:"stage"`
	MigrationID          string             `json:"migration_id"`
	AuthorityMigrationID string             `json:"authority_migration_id"`
	NativeMigrationID    string             `json:"native_migration_id"`
	Destination          cm.MigrationEngine `json:"destination"`
	OperationToken       string             `json:"operation_token"`
	SourceFenceSHA256    string             `json:"source_fence_sha256"`
	OperationFenceSHA256 string             `json:"operation_fence_sha256"`
	ProofKind            string             `json:"proof_kind,omitempty"`
	ProofSHA256          string             `json:"proof_sha256,omitempty"`
	CompletedMemberIDs   []string           `json:"completed_member_ids,omitempty"`
}

func startedRollbackCheckpointStageIndex(stage string) int {
	for index, candidate := range startedRollbackCheckpointStages {
		if candidate == stage {
			return index
		}
	}
	return -1
}

func validateMigrationStartedRollbackCheckpoint(checkpoint MigrationStartedRollbackCheckpoint) error {
	if checkpoint.Format != startedRollbackCheckpointFormat || checkpoint.FormatVersion != startedRollbackCheckpointVersion {
		return fmt.Errorf("%w: unsupported started rollback checkpoint format", ErrMigrationRolloutState)
	}
	stageIndex := startedRollbackCheckpointStageIndex(checkpoint.Stage)
	if stageIndex < 0 {
		return fmt.Errorf("%w: unknown started rollback checkpoint stage", ErrMigrationRolloutState)
	}
	if checkpoint.MigrationID == "" || checkpoint.AuthorityMigrationID == "" || checkpoint.NativeMigrationID == "" || checkpoint.Destination.Engine == "" || checkpoint.Destination.Version == 0 {
		return fmt.Errorf("%w: incomplete started rollback checkpoint identity", ErrMigrationRolloutState)
	}
	if err := validateStartedRollbackToken(checkpoint.OperationToken); err != nil {
		return fmt.Errorf("%w: invalid started rollback checkpoint token", ErrMigrationRolloutState)
	}
	for name, digest := range map[string]string{
		"source fence": checkpoint.SourceFenceSHA256, "operation fence": checkpoint.OperationFenceSHA256,
	} {
		if err := validateStartedRollbackDigest(name, digest); err != nil {
			return err
		}
	}
	if checkpoint.SourceFenceSHA256 != checkpoint.OperationFenceSHA256 {
		return fmt.Errorf("%w: checkpoint source and operation fence digests differ", ErrMigrationRolloutState)
	}
	if stageIndex == 0 {
		if checkpoint.ProofKind != "" || checkpoint.ProofSHA256 != "" || len(checkpoint.CompletedMemberIDs) != 0 {
			return fmt.Errorf("%w: prepared checkpoint contains later-stage proof", ErrMigrationRolloutState)
		}
	} else {
		if checkpoint.ProofKind != startedRollbackProofOwner && checkpoint.ProofKind != startedRollbackProofTarget {
			return fmt.Errorf("%w: checkpoint proof kind is missing", ErrMigrationRolloutState)
		}
		if err := validateStartedRollbackDigest("proof", checkpoint.ProofSHA256); err != nil {
			return err
		}
		if stageIndex == 1 && checkpoint.ProofKind != startedRollbackProofOwner {
			return fmt.Errorf("%w: owner_drained checkpoint requires owner proof", ErrMigrationRolloutState)
		}
		if stageIndex >= 2 && checkpoint.ProofKind != startedRollbackProofTarget {
			return fmt.Errorf("%w: target checkpoint requires target proof", ErrMigrationRolloutState)
		}
	}
	previous := ""
	for _, memberID := range checkpoint.CompletedMemberIDs {
		if strings.TrimSpace(memberID) == "" || memberID <= previous {
			return fmt.Errorf("%w: checkpoint member IDs are not sorted and unique", ErrMigrationRolloutState)
		}
		previous = memberID
	}
	if stageIndex < startedRollbackCheckpointStageIndex(startedRollbackStageQuarantine) && len(checkpoint.CompletedMemberIDs) != 0 {
		return fmt.Errorf("%w: completed member IDs require quarantine_partial or later", ErrMigrationRolloutState)
	}
	return nil
}

// EncodeMigrationStartedRollbackCheckpoint returns canonical checkpoint JSON.
func EncodeMigrationStartedRollbackCheckpoint(checkpoint MigrationStartedRollbackCheckpoint) ([]byte, error) {
	if err := validateMigrationStartedRollbackCheckpoint(checkpoint); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return nil, fmt.Errorf("%w: encode started rollback checkpoint: %v", ErrMigrationRolloutState, err)
	}
	return raw, nil
}

// DecodeMigrationStartedRollbackCheckpoint accepts one bounded canonical JSON
// object and rejects duplicate keys, unknown fields and trailing bytes.
func DecodeMigrationStartedRollbackCheckpoint(raw []byte) (MigrationStartedRollbackCheckpoint, error) {
	var checkpoint MigrationStartedRollbackCheckpoint
	if len(raw) == 0 || int64(len(raw)) > migrationRolloutMaxBytes {
		return checkpoint, fmt.Errorf("%w: checkpoint size is outside 1..%d", ErrMigrationRolloutState, migrationRolloutMaxBytes)
	}
	if err := rejectDuplicateNativeJSONKeys(raw); err != nil {
		return checkpoint, fmt.Errorf("%w: checkpoint has duplicate or malformed JSON: %v", ErrMigrationRolloutState, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&checkpoint); err != nil {
		return checkpoint, fmt.Errorf("%w: decode checkpoint: %v", ErrMigrationRolloutState, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return checkpoint, fmt.Errorf("%w: checkpoint has trailing data", ErrMigrationRolloutState)
	}
	canonical, err := json.Marshal(checkpoint)
	if err != nil || !bytes.Equal(raw, canonical) {
		return checkpoint, fmt.Errorf("%w: checkpoint is not canonical JSON", ErrMigrationRolloutState)
	}
	if err := validateMigrationStartedRollbackCheckpoint(checkpoint); err != nil {
		return checkpoint, err
	}
	return checkpoint, nil
}

// LoadMigrationStartedRollbackCheckpoint reads a bounded regular sidecar.
func LoadMigrationStartedRollbackCheckpoint(path string) (MigrationStartedRollbackCheckpoint, error) {
	var checkpoint MigrationStartedRollbackCheckpoint
	if err := validateMigrationRolloutPath("started rollback checkpoint", path); err != nil {
		return checkpoint, fmt.Errorf("%w: %v", ErrMigrationRolloutState, err)
	}
	raw, err := readMigrationEvidenceFile(path)
	if err != nil {
		return checkpoint, fmt.Errorf("%w: read started rollback checkpoint: %w", ErrMigrationRolloutState, err)
	}
	return DecodeMigrationStartedRollbackCheckpoint(raw)
}

func writeMigrationStartedRollbackCheckpoint(path string, checkpoint MigrationStartedRollbackCheckpoint) error {
	raw, err := EncodeMigrationStartedRollbackCheckpoint(checkpoint)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-started-rollback-checkpoint-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	_, writeErr := tmp.Write(raw)
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}

func validateStartedRollbackCheckpointBinding(state migrationRolloutState, checkpoint MigrationStartedRollbackCheckpoint) error {
	intent := state.StartedRollbackIntent
	if intent == nil {
		return fmt.Errorf("%w: started rollback intent is missing", ErrMigrationRolloutState)
	}
	if checkpoint.MigrationID != intent.MigrationID || checkpoint.AuthorityMigrationID != intent.AuthorityMigrationID || checkpoint.NativeMigrationID != intent.NativeMigrationID || checkpoint.Destination != intent.Destination || checkpoint.OperationToken != intent.OperationToken || checkpoint.SourceFenceSHA256 != intent.SourceFenceSHA256 || checkpoint.OperationFenceSHA256 != intent.OperationFenceSHA256 {
		return fmt.Errorf("%w: checkpoint differs from started rollback intent", ErrMigrationRolloutState)
	}
	stageIndex := startedRollbackCheckpointStageIndex(checkpoint.Stage)
	if stageIndex == startedRollbackCheckpointStageIndex(startedRollbackStagePrepared) {
		if intent.HoldEnded {
			return fmt.Errorf("%w: ended operation cannot use an active checkpoint stage", ErrMigrationRolloutState)
		}
		return nil
	}
	if !intent.HoldStarted {
		return fmt.Errorf("%w: active checkpoint stage requires a bound operation", ErrMigrationRolloutState)
	}
	if stageIndex <= startedRollbackCheckpointStageIndex(startedRollbackStageOwnerDrained) {
		if intent.HoldEnded {
			return fmt.Errorf("%w: ended operation cannot use an active checkpoint stage", ErrMigrationRolloutState)
		}
	} else if !intent.HoldEnded {
		if stageIndex >= startedRollbackCheckpointStageIndex(startedRollbackStageHoldEnded) {
			return fmt.Errorf("%w: hold_ended checkpoint requires an ended operation", ErrMigrationRolloutState)
		}
	}
	return nil
}

func validateStartedRollbackCheckpointSource(cfg MigrationRolloutConfig, state migrationRolloutState, checkpoint MigrationStartedRollbackCheckpoint) error {
	fence, err := cm.ReadMigrationFence(cfg.AuthoritySourceDirectory, state.MigrationID)
	if err != nil {
		return fmt.Errorf("%w: read source fence for checkpoint: %v", ErrMigrationRolloutProof, err)
	}
	if fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination {
		return fmt.Errorf("%w: checkpoint source fence identity changed", ErrMigrationRolloutProof)
	}
	fenceDigest, err := cm.MigrationFenceSHA256(fence)
	if err != nil || fenceDigest != checkpoint.SourceFenceSHA256 {
		return fmt.Errorf("%w: checkpoint source fence digest changed", ErrMigrationRolloutProof)
	}
	if startedRollbackCheckpointStageIndex(checkpoint.Stage) < startedRollbackCheckpointStageIndex(startedRollbackStageHoldEnded) {
		if fence.OperationToken != checkpoint.OperationToken {
			return fmt.Errorf("%w: active checkpoint source operation token changed", ErrMigrationRolloutProof)
		}
	} else if fence.OperationToken != "" {
		return fmt.Errorf("%w: ended checkpoint source operation token remains active", ErrMigrationRolloutProof)
	}
	return nil
}

// AdvanceStartedRollbackCheckpoint persists one monotonic sidecar transition.
// It holds the rollout flock only while reading state and writing the sidecar;
// external owner/target callbacks must run before the next call, outside this
// lock. The local source-fence check is an offline read and therefore requires
// the source Authority writer to be closed.
func (r *MigrationRollout) AdvanceStartedRollbackCheckpoint(ctx context.Context, path string, checkpoint MigrationStartedRollbackCheckpoint) error {
	return r.advanceStartedRollbackCheckpoint(ctx, path, checkpoint, nil, false)
}

// AdvanceStartedRollbackCheckpointResult persists an active operation
// checkpoint from an authenticated live Begin response. It avoids reopening
// the source bbolt writer, but intentionally accepts only prepared through
// quarantine_partial; hold_ended and closed still require a real End response
// and the closed-writer recovery path.
func (r *MigrationRollout) AdvanceStartedRollbackCheckpointResult(ctx context.Context, path string, checkpoint MigrationStartedRollbackCheckpoint, result cm.MigrationAdminResult) error {
	stageIndex := startedRollbackCheckpointStageIndex(checkpoint.Stage)
	if stageIndex < 0 || stageIndex >= startedRollbackCheckpointStageIndex(startedRollbackStageHoldEnded) {
		return fmt.Errorf("%w: live operation result cannot advance ended checkpoint stages", ErrMigrationRolloutState)
	}
	operation := cm.MigrationOperation{MigrationID: checkpoint.MigrationID, Token: checkpoint.OperationToken, FenceSHA256: checkpoint.OperationFenceSHA256}
	if err := cm.ValidateMigrationOperationBeginResult(result, operation); err != nil {
		return fmt.Errorf("%w: validate live operation begin response for checkpoint: %v", ErrMigrationRolloutProof, err)
	}
	return r.advanceStartedRollbackCheckpoint(ctx, path, checkpoint, result.Fence, false)
}

// AdvanceStartedRollbackCheckpointEndResult persists hold_ended or closed
// from an authenticated live End response. It requires the exact immutable
// base fence with an empty operation token and never reopens source bbolt.
func (r *MigrationRollout) AdvanceStartedRollbackCheckpointEndResult(ctx context.Context, path string, checkpoint MigrationStartedRollbackCheckpoint, operation cm.MigrationOperation, result cm.MigrationAdminResult) error {
	stageIndex := startedRollbackCheckpointStageIndex(checkpoint.Stage)
	if stageIndex < startedRollbackCheckpointStageIndex(startedRollbackStageHoldEnded) {
		return fmt.Errorf("%w: live operation end result cannot advance an active checkpoint stage", ErrMigrationRolloutState)
	}
	if operation.MigrationID != checkpoint.MigrationID || operation.Token != checkpoint.OperationToken || operation.FenceSHA256 != checkpoint.OperationFenceSHA256 {
		return fmt.Errorf("%w: checkpoint operation differs from durable identity", ErrMigrationRolloutState)
	}
	if err := cm.ValidateMigrationOperationEndResult(result, operation); err != nil {
		return fmt.Errorf("%w: validate live operation end response for checkpoint: %v", ErrMigrationRolloutProof, err)
	}
	return r.advanceStartedRollbackCheckpoint(ctx, path, checkpoint, result.Fence, true)
}

func (r *MigrationRollout) advanceStartedRollbackCheckpoint(ctx context.Context, path string, checkpoint MigrationStartedRollbackCheckpoint, liveFence *cm.MigrationFence, ended bool) error {
	_ = ctx
	if err := r.validateManagedPaths(); err != nil {
		return err
	}
	if err := validateMigrationRolloutPath("started rollback checkpoint", path); err != nil {
		return err
	}
	statePath, err := filepath.Abs(filepath.Clean(r.cfg.StatePath))
	if err != nil {
		return err
	}
	checkpointPath, err := filepath.Abs(filepath.Clean(path))
	if err != nil || checkpointPath == statePath {
		return fmt.Errorf("%w: checkpoint path aliases rollout state", ErrMigrationRolloutState)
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
	if err := validateMigrationStartedRollbackCheckpoint(checkpoint); err != nil {
		return err
	}
	if err := validateStartedRollbackCheckpointBinding(state, checkpoint); err != nil {
		return err
	}
	if liveFence == nil {
		if err := validateStartedRollbackCheckpointSource(r.cfg, state, checkpoint); err != nil {
			return err
		}
	} else if err := validateStartedRollbackCheckpointLiveSource(state, checkpoint, *liveFence, ended); err != nil {
		return err
	}
	existing, loadErr := LoadMigrationStartedRollbackCheckpoint(path)
	checkpointExists := loadErr == nil
	if loadErr != nil && !errors.Is(loadErr, os.ErrNotExist) {
		return loadErr
	}
	if !checkpointExists {
		if checkpoint.Stage != startedRollbackStagePrepared {
			return fmt.Errorf("%w: first checkpoint must be prepared", ErrMigrationRolloutState)
		}
	} else {
		if err := validateStartedRollbackCheckpointBinding(state, existing); err != nil {
			return err
		}
		oldIndex := startedRollbackCheckpointStageIndex(existing.Stage)
		newIndex := startedRollbackCheckpointStageIndex(checkpoint.Stage)
		if newIndex < oldIndex {
			return fmt.Errorf("%w: checkpoint stage regressed", ErrMigrationRolloutState)
		}
		if newIndex == oldIndex {
			if newIndex != startedRollbackCheckpointStageIndex(startedRollbackStageQuarantine) || existing.ProofKind != checkpoint.ProofKind || existing.ProofSHA256 != checkpoint.ProofSHA256 || !startedRollbackMemberSetSuperset(checkpoint.CompletedMemberIDs, existing.CompletedMemberIDs) {
				if existing.Stage != checkpoint.Stage || existing.ProofKind != checkpoint.ProofKind || existing.ProofSHA256 != checkpoint.ProofSHA256 || len(existing.CompletedMemberIDs) != len(checkpoint.CompletedMemberIDs) {
					return fmt.Errorf("%w: repeated checkpoint is not idempotent", ErrMigrationRolloutState)
				}
			}
		} else if newIndex != oldIndex+1 {
			return fmt.Errorf("%w: checkpoint stage skipped", ErrMigrationRolloutState)
		}
	}
	return writeMigrationStartedRollbackCheckpoint(path, checkpoint)
}

func validateStartedRollbackCheckpointLiveSource(state migrationRolloutState, checkpoint MigrationStartedRollbackCheckpoint, fence cm.MigrationFence, ended bool) error {
	if fence.MigrationID != checkpoint.MigrationID || fence.AuthorityMigrationID != state.AuthorityMigrationID || fence.NativeMigrationID != state.NativeMigrationID || fence.Destination != state.Destination {
		return fmt.Errorf("%w: live checkpoint source fence identity changed", ErrMigrationRolloutProof)
	}
	if ended {
		if fence.OperationToken != "" {
			return fmt.Errorf("%w: live checkpoint source operation token remains active", ErrMigrationRolloutProof)
		}
	} else if fence.OperationToken != checkpoint.OperationToken {
		return fmt.Errorf("%w: live checkpoint source operation token changed", ErrMigrationRolloutProof)
	}
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil || digest != checkpoint.SourceFenceSHA256 {
		return fmt.Errorf("%w: live checkpoint source fence digest changed", ErrMigrationRolloutProof)
	}
	return nil
}

func startedRollbackMemberSetSuperset(candidate, previous []string) bool {
	if len(candidate) < len(previous) {
		return false
	}
	candidateIndex := 0
	for _, memberID := range previous {
		for candidateIndex < len(candidate) && candidate[candidateIndex] < memberID {
			candidateIndex++
		}
		if candidateIndex == len(candidate) || candidate[candidateIndex] != memberID {
			return false
		}
		candidateIndex++
	}
	return true
}
