package clusterruntime

import (
	"context"
	"fmt"
	"strings"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// HashiCorpStartedRollbackExecutorConfig describes the caller-owned pieces
// needed to construct a manifest-bound started rollback executor. The factory
// only assembles existing callbacks and offline completion directories; it
// does not create target stop, wait, inventory, quarantine, or Authority
// lifecycle callbacks.
type HashiCorpStartedRollbackExecutorConfig struct {
	Rollout        *MigrationRollout
	CheckpointPath string

	OwnerDrain func(context.Context, cm.MigrationOperation, func(context.Context) error) error
	// OwnerDrainSource binds the owner-drain and Authority End callbacks to one
	// Begin/End source. Begin remains an explicit callback because the executor
	// API supplies it without the durable operation argument; callers must bind
	// that callback to the same authenticated Authority operation. The source
	// cannot be mixed with explicit OwnerDrain or End callbacks.
	OwnerDrainSource MigrationOwnerDrainOperationSource
	Begin            func(context.Context) (cm.MigrationAdminResult, error)
	LiveStatus       func(context.Context) (cm.MigrationAdminResult, error)
	OwnerProof       func(context.Context) (MigrationStartedRollbackProof, error)
	// TargetStopAndInventory must invoke the authenticated per-member target
	// stop supervisor and post-stop inventory producer. It is caller-owned; the
	// factory only invokes it immediately before loading the published markers.
	TargetStopAndInventory func(context.Context) error
	// TargetStopInventorySet is the typed per-member assembly path. It is
	// mutually exclusive with TargetStopAndInventory and returns the canonical
	// completion records produced by the manifest-bound supervisors directly.
	TargetStopInventorySet *HashiCorpTargetStopInventorySet
	// QuarantineMember is the legacy per-member retry boundary. The batch form
	// may be supplied instead when the caller can validate and move all pending
	// roots in one idempotent attempt.
	QuarantineMember  func(context.Context, MigrationStartedRollbackMemberProof) error
	QuarantineMembers func(context.Context, []MigrationStartedRollbackMemberProof) error
	End               func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
	EndStatus         func(context.Context) (cm.MigrationAdminResult, error)

	TargetCompletionDirectories map[string]string
	TargetIntentDirectories     map[string]string
	TargetIdentity              string
	PreStopFrontierSHA256       string
}

// NewHashiCorpStartedRollbackExecutor validates and assembles a strict
// HashiCorp started rollback executor. All lifecycle callbacks are required so
// a caller cannot accidentally construct an executor that reaches a later
// stage with a missing owner drain, Authority operation, quarantine, or End
// boundary. Completion and intent maps are copied after their keys are bound
// to the configured target manifest; marker files are intentionally loaded at
// Run time, after the target supervisor has published them.
func NewHashiCorpStartedRollbackExecutor(cfg HashiCorpStartedRollbackExecutorConfig) (*StartedRollbackExecutor, error) {
	if cfg.Rollout == nil {
		return nil, fmt.Errorf("%w: HashiCorp started rollback rollout is nil", ErrMigrationRolloutState)
	}
	if err := cfg.Rollout.validateManagedPaths(); err != nil {
		return nil, err
	}
	if cfg.Rollout.cfg.Destination.Engine != cm.EngineHashiCorpRaft {
		return nil, fmt.Errorf("%w: HashiCorp started rollback requires HashiCorp destination", ErrMigrationRolloutState)
	}
	if err := validateMigrationRolloutPath("started rollback checkpoint", cfg.CheckpointPath); err != nil {
		return nil, err
	}
	if cfg.OwnerDrainSource != nil {
		if cfg.OwnerDrain != nil || cfg.End != nil {
			return nil, fmt.Errorf("%w: HashiCorp started rollback owner-drain source cannot be mixed with explicit owner drain or End callbacks", ErrMigrationRolloutState)
		}
		adapter := MigrationOwnerDrainOperationAdapter{Source: cfg.OwnerDrainSource}
		cfg.OwnerDrain = adapter.Bind()
		cfg.End = func(ctx context.Context, operation cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			return adapter.End(ctx, operation)
		}
	}
	if (cfg.TargetStopAndInventory == nil) == (cfg.TargetStopInventorySet == nil) {
		return nil, fmt.Errorf("%w: exactly one target stop and inventory assembly is required", ErrMigrationRolloutState)
	}
	for _, required := range []struct {
		name    string
		missing bool
	}{
		{"owner drain", cfg.OwnerDrain == nil},
		{"Authority Begin", cfg.Begin == nil},
		{"Authority status", cfg.LiveStatus == nil},
		{"owner proof", cfg.OwnerProof == nil},
		{"quarantine", cfg.QuarantineMember == nil && cfg.QuarantineMembers == nil},
		{"Authority End", cfg.End == nil},
		{"Authority EndStatus", cfg.EndStatus == nil},
	} {
		if required.missing {
			return nil, fmt.Errorf("%w: HashiCorp started rollback %s callback is required", ErrMigrationRolloutState, required.name)
		}
	}
	if cfg.TargetCompletionDirectories == nil || cfg.TargetIntentDirectories == nil {
		return nil, fmt.Errorf("%w: HashiCorp started rollback completion and intent directory maps are required", ErrMigrationRolloutProof)
	}
	if strings.TrimSpace(cfg.TargetIdentity) == "" {
		return nil, fmt.Errorf("%w: HashiCorp started rollback target identity is empty", ErrMigrationRolloutProof)
	}
	if err := validateSHA256Digest("target pre-stop frontier", cfg.PreStopFrontierSHA256); err != nil {
		return nil, err
	}
	manifestPath := cfg.Rollout.cfg.HashiCorpTargetManifestPath
	if manifestPath == "" {
		return nil, fmt.Errorf("%w: HashiCorp started rollback target manifest is required", ErrMigrationRolloutProof)
	}
	manifest, err := cm.LoadHashiCorpTargetManifest(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("%w: load HashiCorp target manifest: %v", ErrMigrationRolloutProof, err)
	}
	completionDirectories, err := copyManifestDirectoryMap(manifest, cfg.TargetCompletionDirectories, "completion")
	if err != nil {
		return nil, err
	}
	intentDirectories, err := copyManifestDirectoryMap(manifest, cfg.TargetIntentDirectories, "intent")
	if err != nil {
		return nil, err
	}
	var stopSet *HashiCorpTargetStopInventorySet
	if cfg.TargetStopInventorySet != nil {
		if err := bindHashiCorpTargetStopInventorySet(*cfg.TargetStopInventorySet, manifest, completionDirectories, intentDirectories); err != nil {
			return nil, err
		}
		copied := *cfg.TargetStopInventorySet
		copied.Manifest.Members = append([]cm.HashiCorpTargetMember(nil), copied.Manifest.Members...)
		copied.Supervisors = copyHashiCorpTargetStopSupervisors(copied.Supervisors)
		stopSet = &copied
	}
	executor := &StartedRollbackExecutor{
		Rollout: cfg.Rollout, CheckpointPath: cfg.CheckpointPath,
		OwnerDrain: cfg.OwnerDrain, Begin: cfg.Begin, LiveStatus: cfg.LiveStatus,
		OwnerProof: cfg.OwnerProof, QuarantineMember: cfg.QuarantineMember, QuarantineMembers: cfg.QuarantineMembers,
		End: cfg.End, EndStatus: cfg.EndStatus,
		TargetIdentity: cfg.TargetIdentity, PreStopFrontierSHA256: cfg.PreStopFrontierSHA256,
	}
	// Keep the lifecycle callback and marker maps in one strict completion
	// source. The executor's public TargetProof field remains unavailable to
	// this factory, so callers cannot accidentally supply a second evidence
	// source or bypass the target stop/inventory callback.
	executor.TargetCompletions = func(ctx context.Context) ([]MigrationStartedRollbackTargetCompletion, error) {
		if stopSet != nil {
			// The typed assembly is the strict production boundary: stop every
			// manifest member and verify its target-owned stopped marker before
			// collecting any post-stop inventory. Keep the legacy callback path
			// unchanged because its caller owns its lifecycle ordering.
			return stopSet.RunAllStoppedThenInventory(ctx)
		}
		if err := cfg.TargetStopAndInventory(ctx); err != nil {
			return nil, err
		}
		current, err := cm.LoadHashiCorpTargetManifest(cfg.Rollout.cfg.HashiCorpTargetManifestPath)
		if err != nil {
			return nil, fmt.Errorf("%w: reload HashiCorp target manifest: %v", ErrMigrationRolloutProof, err)
		}
		completions, err := LoadMigrationStartedRollbackTargetCompletionsForManifest(current, completionDirectories, intentDirectories)
		if err != nil {
			return nil, err
		}
		return completions, nil
	}
	return executor, nil
}

func bindHashiCorpTargetStopInventorySet(set HashiCorpTargetStopInventorySet, manifest cm.HashiCorpTargetManifest, completionDirectories, intentDirectories map[string]string) error {
	if set.Manifest.MigrationID != manifest.MigrationID || set.Manifest.TargetDigest != manifest.TargetDigest || set.Manifest.ClusterID != manifest.ClusterID || set.Manifest.GroupID != manifest.GroupID || set.Manifest.Generation != manifest.Generation || set.Manifest.Epoch != manifest.Epoch || len(set.Manifest.Members) != len(manifest.Members) {
		return fmt.Errorf("%w: target stop inventory set manifest differs from rollout manifest", ErrMigrationRolloutProof)
	}
	for i, member := range manifest.Members {
		if set.Manifest.Members[i] != member {
			return fmt.Errorf("%w: target stop inventory set member differs for %q", ErrMigrationRolloutProof, member.NodeID)
		}
		supervisor, ok := set.Supervisors[member.NodeID]
		if !ok || supervisor.CompletionDirectory != completionDirectories[member.NodeID] || supervisor.Request.IntentPath != cm.HashiCorpTargetStopIntentPath(intentDirectories[member.NodeID]) {
			return fmt.Errorf("%w: target stop inventory set paths differ for %q", ErrMigrationRolloutProof, member.NodeID)
		}
	}
	if len(set.Supervisors) != len(manifest.Members) {
		return fmt.Errorf("%w: target stop inventory set members are incomplete", ErrMigrationRolloutProof)
	}
	return nil
}

func copyHashiCorpTargetStopSupervisors(source map[string]HashiCorpTargetStopSupervisor) map[string]HashiCorpTargetStopSupervisor {
	copied := make(map[string]HashiCorpTargetStopSupervisor, len(source))
	for memberID, supervisor := range source {
		copied[memberID] = supervisor
	}
	return copied
}

func copyManifestDirectoryMap(manifest cm.HashiCorpTargetManifest, source map[string]string, kind string) (map[string]string, error) {
	if len(source) != len(manifest.Members) {
		return nil, fmt.Errorf("%w: HashiCorp started rollback %s directory map has %d members, want %d", ErrMigrationRolloutProof, kind, len(source), len(manifest.Members))
	}
	known := make(map[string]struct{}, len(manifest.Members))
	for _, member := range manifest.Members {
		known[member.NodeID] = struct{}{}
	}
	copyMap := make(map[string]string, len(source))
	for memberID, directory := range source {
		if _, ok := known[memberID]; !ok {
			return nil, fmt.Errorf("%w: HashiCorp started rollback %s directory map has unknown member %q", ErrMigrationRolloutProof, kind, memberID)
		}
		if strings.TrimSpace(directory) == "" {
			return nil, fmt.Errorf("%w: HashiCorp started rollback %s directory for member %q is empty", ErrMigrationRolloutProof, kind, memberID)
		}
		copyMap[memberID] = directory
	}
	return copyMap, nil
}
