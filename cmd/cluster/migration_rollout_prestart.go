package clusterruntime

import (
	"fmt"
	"path/filepath"
	"strings"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// loadHashiCorpPreStartPlanBinding loads the immutable plan/checkpoint pair
// without scanning the source or target trees. It is used while creating the
// rollout state so the exact plan path and digest become durable before any
// external lifecycle command runs.
func (r *MigrationRollout) loadHashiCorpPreStartPlanBinding(authority cm.AuthorityMigrationManifest) (cm.HashiCorpPreStartPlan, string, error) {
	var zero cm.HashiCorpPreStartPlan
	if strings.TrimSpace(r.cfg.HashiCorpPreStartPlanPath) == "" {
		return zero, "", nil
	}
	plan, err := cm.LoadHashiCorpPreStartPlan(r.cfg.HashiCorpPreStartPlanPath)
	if err != nil {
		return zero, "", fmt.Errorf("%w: load HashiCorp pre-start plan: %v", ErrMigrationRolloutState, err)
	}
	checkpoint, err := cm.LoadHashiCorpPreStartCheckpoint(r.cfg.HashiCorpPreStartCheckpointPath)
	if err != nil {
		return zero, "", fmt.Errorf("%w: load HashiCorp pre-start checkpoint: %v", ErrMigrationRolloutState, err)
	}
	if err := cm.ValidateHashiCorpPreStartCheckpoint(plan, checkpoint); err != nil {
		return zero, "", fmt.Errorf("%w: validate HashiCorp pre-start checkpoint: %v", ErrMigrationRolloutState, err)
	}
	planSHA, err := cm.HashiCorpPreStartPlanSHA256(plan)
	if err != nil {
		return zero, "", err
	}
	target, err := cm.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return zero, "", fmt.Errorf("%w: load HashiCorp pre-start target: %v", ErrMigrationRolloutState, err)
	}
	if plan.AuthorityMigrationID != authority.MigrationID || plan.Authority != authority || plan.TargetMigrationID != target.MigrationID {
		return zero, "", fmt.Errorf("%w: HashiCorp pre-start plan identity differs from rollout", ErrMigrationRolloutState)
	}
	if plan.SourceDirectory != mustAbsRolloutPath(r.cfg.AuthoritySourceDirectory) || plan.ReceiptPath != mustAbsRolloutPath(r.cfg.HashiCorpConversionReceiptPath) || plan.SeedInventoryPath != mustAbsRolloutPath(r.cfg.HashiCorpFirstStartSeedInventoryPath) || plan.RestoreBundlePath != mustAbsRolloutPath(r.cfg.HashiCorpFirstStartRestoreBundlePath) || plan.SourceMembershipPath != optionalAbsRolloutPath(r.cfg.HashiCorpSourceMembershipEvidencePath) || plan.SourceCapturePath != optionalAbsRolloutPath(r.cfg.HashiCorpSourceCapturePath) {
		return zero, "", fmt.Errorf("%w: HashiCorp pre-start plan evidence paths differ from rollout", ErrMigrationRolloutState)
	}
	if plan.TargetDigest != target.TargetDigest {
		return zero, "", fmt.Errorf("%w: HashiCorp pre-start target digest differs from rollout", ErrMigrationRolloutState)
	}
	if err := r.validateHashiCorpPreStartPlanMaps(plan); err != nil {
		return zero, "", err
	}
	return plan, planSHA, nil
}

func (r *MigrationRollout) inspectHashiCorpPreStartPackage(authority cm.AuthorityMigrationManifest) (string, error) {
	plan, _, err := r.loadHashiCorpPreStartPlanBinding(authority)
	if err != nil {
		return "", err
	}
	spec, err := r.hashiCorpPreStartExecutorSpec(authority, plan)
	if err != nil {
		return "", err
	}
	if _, err := cm.InspectHashiCorpPreStartPlan(spec); err != nil {
		return "", fmt.Errorf("%w: inspect HashiCorp pre-start package before Start: %v", ErrMigrationRolloutProof, err)
	}
	return cm.HashiCorpPreStartPlanSHA256(plan)
}

func (r *MigrationRollout) hashiCorpPreStartExecutorSpec(authority cm.AuthorityMigrationManifest, plan cm.HashiCorpPreStartPlan) (cm.HashiCorpPreStartExecutorSpec, error) {
	target, err := cm.LoadHashiCorpTargetManifest(r.cfg.HashiCorpTargetManifestPath)
	if err != nil {
		return cm.HashiCorpPreStartExecutorSpec{}, fmt.Errorf("%w: load HashiCorp pre-start target before Start: %v", ErrMigrationRolloutProof, err)
	}
	return cm.HashiCorpPreStartExecutorSpec{
		SourceDirectory: authoritySourcePath(r.cfg.AuthoritySourceDirectory), Authority: authority,
		Target: target, ReceiptPath: r.cfg.HashiCorpConversionReceiptPath,
		SourceCapturePath: r.cfg.HashiCorpSourceCapturePath, SourceMembershipPath: r.cfg.HashiCorpSourceMembershipEvidencePath,
		SeedInventoryPath: r.cfg.HashiCorpFirstStartSeedInventoryPath, RestoreBundlePath: r.cfg.HashiCorpFirstStartRestoreBundlePath,
		AuthorityDirectories: r.cfg.HashiCorpAuthorityDestinationDirectories, StateDirectories: r.cfg.HashiCorpTargetStateDirectories,
		AuthorityQuarantines: r.cfg.HashiCorpAuthorityQuarantineDirectories, SeedQuarantineRoot: plan.SeedQuarantineRoot,
		PlanPath: r.cfg.HashiCorpPreStartPlanPath, CheckpointPath: r.cfg.HashiCorpPreStartCheckpointPath,
	}, nil
}

func (r *MigrationRollout) loadHashiCorpMaterializationBinding(authority cm.AuthorityMigrationManifest) (string, error) {
	if strings.TrimSpace(r.cfg.HashiCorpMaterializationCheckpointPath) == "" {
		return "", nil
	}
	plan, _, err := r.loadHashiCorpPreStartPlanBinding(authority)
	if err != nil {
		return "", err
	}
	spec, err := r.hashiCorpPreStartExecutorSpec(authority, plan)
	if err != nil {
		return "", err
	}
	marker, err := cm.InspectHashiCorpMaterialization(cm.HashiCorpMaterializationSpec{
		PreStart: spec, CheckpointPath: r.cfg.HashiCorpMaterializationCheckpointPath,
	})
	if err != nil {
		return "", fmt.Errorf("%w: inspect HashiCorp materialization checkpoint: %v", ErrMigrationRolloutState, err)
	}
	return cm.HashiCorpMaterializationCheckpointSHA256(marker)
}

func (r *MigrationRollout) inspectHashiCorpMaterializationPackage(authority cm.AuthorityMigrationManifest) (string, error) {
	plan, _, err := r.loadHashiCorpPreStartPlanBinding(authority)
	if err != nil {
		return "", err
	}
	spec, err := r.hashiCorpPreStartExecutorSpec(authority, plan)
	if err != nil {
		return "", err
	}
	marker, err := cm.InspectHashiCorpMaterialization(cm.HashiCorpMaterializationSpec{
		PreStart: spec, CheckpointPath: r.cfg.HashiCorpMaterializationCheckpointPath,
	})
	if err != nil {
		return "", fmt.Errorf("%w: inspect HashiCorp materialization checkpoint before Start: %v", ErrMigrationRolloutProof, err)
	}
	return cm.HashiCorpMaterializationCheckpointSHA256(marker)
}

// validateHashiCorpMaterializationBeforeTargetReadback closes the window
// between StartCommand and target confirmation. The marker was checked before
// Start, but target readback must bind to the same immutable offline package
// before any proof or serving transition can advance.
func (r *MigrationRollout) validateHashiCorpMaterializationBeforeTargetReadback(state migrationRolloutState, authority cm.AuthorityMigrationManifest) error {
	if state.HashiCorpMaterializationCheckpointPath == "" {
		return nil
	}
	markerSHA, err := r.inspectHashiCorpMaterializationPackage(authority)
	if err != nil {
		return err
	}
	if markerSHA != state.HashiCorpMaterializationCheckpointSHA256 {
		return fmt.Errorf("%w: HashiCorp materialization checkpoint changed before target readback", ErrMigrationRolloutProof)
	}
	return nil
}

func (r *MigrationRollout) validateHashiCorpPreStartPlanMaps(plan cm.HashiCorpPreStartPlan) error {
	wantRoots := make(map[string]string, len(plan.Members))
	wantStates := make(map[string]string, len(plan.Members))
	wantQuarantines := make(map[string]string, len(plan.Members))
	for _, member := range plan.Members {
		wantRoots[member.NodeID] = member.AuthorityDirectory
		wantStates[member.NodeID] = member.StateDirectory
		wantQuarantines[member.NodeID] = member.AuthorityQuarantine
	}
	if !sameRolloutPathMap(wantRoots, r.cfg.HashiCorpAuthorityDestinationDirectories) || !sameRolloutPathMap(wantStates, r.cfg.HashiCorpTargetStateDirectories) || !sameRolloutPathMap(wantQuarantines, r.cfg.HashiCorpAuthorityQuarantineDirectories) {
		return fmt.Errorf("%w: HashiCorp pre-start member paths differ from rollout", ErrMigrationRolloutState)
	}
	return nil
}

func (r *MigrationRollout) validateHashiCorpPreStartState(state migrationRolloutState) error {
	configured := strings.TrimSpace(r.cfg.HashiCorpPreStartPlanPath) != ""
	if !configured {
		if state.HashiCorpPreStartPlanPath != "" || state.HashiCorpPreStartCheckpointPath != "" || state.HashiCorpPreStartPlanSHA256 != "" || state.HashiCorpMaterializationCheckpointPath != "" || state.HashiCorpMaterializationCheckpointSHA256 != "" {
			return fmt.Errorf("%w: rollout config omits HashiCorp pre-start package bound by state", ErrMigrationRolloutState)
		}
		return nil
	}
	if state.HashiCorpPreStartPlanPath != r.cfg.HashiCorpPreStartPlanPath || state.HashiCorpPreStartCheckpointPath != r.cfg.HashiCorpPreStartCheckpointPath {
		return fmt.Errorf("%w: HashiCorp pre-start paths differ from durable state", ErrMigrationRolloutState)
	}
	if (state.HashiCorpMaterializationCheckpointPath == "") != (r.cfg.HashiCorpMaterializationCheckpointPath == "") {
		return fmt.Errorf("%w: HashiCorp materialization checkpoint configuration differs from durable state", ErrMigrationRolloutState)
	}
	if state.HashiCorpMaterializationCheckpointPath != "" && state.HashiCorpMaterializationCheckpointPath != r.cfg.HashiCorpMaterializationCheckpointPath {
		return fmt.Errorf("%w: HashiCorp materialization checkpoint path differs from durable state", ErrMigrationRolloutState)
	}
	authority, err := cm.ValidateAuthorityMigrationSource(r.cfg.AuthoritySourceDirectory, state.Destination.Engine)
	if err != nil {
		return fmt.Errorf("%w: validate source for HashiCorp pre-start state: %v", ErrMigrationRolloutState, err)
	}
	_, planSHA, err := r.loadHashiCorpPreStartPlanBinding(authority)
	if err != nil {
		return err
	}
	if planSHA != state.HashiCorpPreStartPlanSHA256 {
		return fmt.Errorf("%w: HashiCorp pre-start plan changed after rollout state", ErrMigrationRolloutState)
	}
	if state.HashiCorpMaterializationCheckpointPath != "" {
		markerSHA, markerErr := r.loadHashiCorpMaterializationBinding(authority)
		if markerErr != nil {
			return markerErr
		}
		if markerSHA != state.HashiCorpMaterializationCheckpointSHA256 {
			return fmt.Errorf("%w: HashiCorp materialization checkpoint changed after rollout state", ErrMigrationRolloutState)
		}
	}
	return nil
}

func sameRolloutPathMap(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for id, path := range left {
		if filepath.Clean(path) != filepath.Clean(right[id]) {
			return false
		}
	}
	return true
}

func mustAbsRolloutPath(path string) string {
	absolute, _ := filepath.Abs(filepath.Clean(path))
	return absolute
}

func optionalAbsRolloutPath(path string) string {
	if strings.TrimSpace(path) == "" {
		return ""
	}
	return mustAbsRolloutPath(path)
}

func authoritySourcePath(path string) string { return mustAbsRolloutPath(path) }
