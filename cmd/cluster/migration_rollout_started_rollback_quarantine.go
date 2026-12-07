package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

// PersistStartedRollbackQuarantineCheckpoint records the completed member set
// after an idempotent quarantine callback. It accepts target_stopped as the
// first stage and quarantine_partial thereafter; Authority End remains a
// separate operation.
func (r *MigrationRollout) PersistStartedRollbackQuarantineCheckpoint(ctx context.Context, path string, proof MigrationStartedRollbackProof, result cm.MigrationAdminResult, completed []string) error {
	if ctx == nil {
		return fmt.Errorf("%w: quarantine checkpoint context is nil", ErrMigrationRolloutState)
	}
	digest, err := r.ValidateStartedRollbackProofResult(ctx, proof, result)
	if err != nil {
		return err
	}
	if proof.Kind != startedRollbackProofTarget || proof.Target == nil {
		return fmt.Errorf("%w: quarantine checkpoint requires a target proof", ErrMigrationRolloutProof)
	}
	ids := append([]string(nil), completed...)
	sort.Strings(ids)
	for i := 1; i < len(ids); i++ {
		if ids[i] == ids[i-1] {
			return fmt.Errorf("%w: duplicate quarantined member %q", ErrMigrationRolloutProof, ids[i])
		}
	}
	want := make(map[string]struct{}, len(proof.Target.Members))
	for _, member := range proof.Target.Members {
		want[member.MemberID] = struct{}{}
	}
	for _, id := range ids {
		if _, ok := want[id]; !ok {
			return fmt.Errorf("%w: quarantined member %q is absent from target proof", ErrMigrationRolloutProof, id)
		}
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
		return fmt.Errorf("%w: quarantine checkpoint requires a durable started rollback intent", ErrMigrationRolloutState)
	}
	intent := *state.StartedRollbackIntent
	checkpoint, loadErr := LoadMigrationStartedRollbackCheckpoint(path)
	if loadErr != nil {
		if !errors.Is(loadErr, os.ErrNotExist) {
			return loadErr
		}
		return fmt.Errorf("%w: quarantine checkpoint requires target_stopped stage", ErrMigrationRolloutState)
	}
	if err := validateStartedRollbackCheckpointBinding(state, checkpoint); err != nil {
		return err
	}
	stage := startedRollbackCheckpointStageIndex(checkpoint.Stage)
	if stage < startedRollbackCheckpointStageIndex(startedRollbackStageTargetStopped) {
		return fmt.Errorf("%w: quarantine checkpoint requires target_stopped stage", ErrMigrationRolloutState)
	}
	if checkpoint.ProofKind != startedRollbackProofTarget || checkpoint.ProofSHA256 != digest {
		return fmt.Errorf("%w: quarantine proof differs from checkpoint", ErrMigrationRolloutProof)
	}
	if stage >= startedRollbackCheckpointStageIndex(startedRollbackStageQuarantine) && !startedRollbackMemberSetSuperset(ids, checkpoint.CompletedMemberIDs) {
		return fmt.Errorf("%w: quarantine checkpoint would lose completed members", ErrMigrationRolloutState)
	}
	checkpoint = makeStartedRollbackExecutorCheckpoint(intent, startedRollbackStageQuarantine, startedRollbackProofTarget, digest, ids...)
	return r.AdvanceStartedRollbackCheckpointResult(ctx, path, checkpoint, result)
}
