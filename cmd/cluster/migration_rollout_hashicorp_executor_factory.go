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
	Begin      func(context.Context) (cm.MigrationAdminResult, error)
	LiveStatus func(context.Context) (cm.MigrationAdminResult, error)
	OwnerProof func(context.Context) (MigrationStartedRollbackProof, error)
	// TargetStopAndInventory must invoke the authenticated per-member target
	// stop supervisor and post-stop inventory producer. It is caller-owned; the
	// factory only invokes it immediately before loading the published markers.
	TargetStopAndInventory func(context.Context) error
	QuarantineMember       func(context.Context, MigrationStartedRollbackMemberProof) error
	End                    func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error)
	EndStatus              func(context.Context) (cm.MigrationAdminResult, error)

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
	for _, required := range []struct {
		name    string
		missing bool
	}{
		{"owner drain", cfg.OwnerDrain == nil},
		{"Authority Begin", cfg.Begin == nil},
		{"Authority status", cfg.LiveStatus == nil},
		{"owner proof", cfg.OwnerProof == nil},
		{"target stop and inventory", cfg.TargetStopAndInventory == nil},
		{"quarantine", cfg.QuarantineMember == nil},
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
	executor := &StartedRollbackExecutor{
		Rollout: cfg.Rollout, CheckpointPath: cfg.CheckpointPath,
		OwnerDrain: cfg.OwnerDrain, Begin: cfg.Begin, LiveStatus: cfg.LiveStatus,
		OwnerProof: cfg.OwnerProof, QuarantineMember: cfg.QuarantineMember,
		End: cfg.End, EndStatus: cfg.EndStatus,
		TargetIdentity: cfg.TargetIdentity, PreStopFrontierSHA256: cfg.PreStopFrontierSHA256,
	}
	// Keep the lifecycle callback and marker maps in one strict completion
	// source. The executor's public TargetProof field remains unavailable to
	// this factory, so callers cannot accidentally supply a second evidence
	// source or bypass the target stop/inventory callback.
	executor.TargetCompletions = func(ctx context.Context) ([]MigrationStartedRollbackTargetCompletion, error) {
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
