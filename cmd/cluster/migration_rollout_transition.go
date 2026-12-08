package clusterruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raftstore"
)

type migrationInitializationTransitionChain struct {
	Authority cm.AuthorityMigrationManifest
	Target    cm.HashiCorpTargetManifest
	Source    []byte
	Intent    cm.HashiCorpFirstStartActivationTransitionIntent
	IntentRaw []byte
	Proof     cm.HashiCorpInitializationTransitionProofSet
	ProofRaw  []byte
	Plan      cm.HashiCorpFirstStartServingReleasePlan
}

func migrationTransitionFileExists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (r *MigrationRollout) initializationTransitionBase(ctx context.Context, state migrationRolloutState) (migrationInitializationTransitionChain, error) {
	var zero migrationInitializationTransitionChain
	if ctx == nil {
		return zero, ErrMigrationRolloutState
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := r.validateInitializationTransitionConfigBinding(state); err != nil {
		return zero, err
	}
	a, target, _, source, err := loadMigrationInitializationTransitionSource(ctx, r.cfg)
	if err != nil {
		return zero, err
	}
	if err := r.validateExistingReceiptRolloutID(state); err != nil {
		return zero, err
	}
	native, err := readNativeMigrationManifest(r.cfg.NativeManifestPath)
	if err != nil {
		return zero, err
	}
	if native.MigrationID != state.NativeMigrationID {
		return zero, ErrMigrationRolloutState
	}
	if err := ValidateNativeMigrationCutAgainstAuthorityManifest(native.Source, a, r.cfg.Destination); err != nil {
		return zero, err
	}
	if err := validateNativeSources(native); err != nil {
		return zero, err
	}
	if err := r.validateHashiCorpSourceMembership(a); err != nil {
		return zero, err
	}
	tr := state.HashiCorpInitializationTransition
	if tr.Evidence != nil {
		if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, a.Source, *tr.Evidence); err != nil {
			return zero, err
		}
	}
	return migrationInitializationTransitionChain{Authority: a, Target: target, Source: source}, nil
}

// This method never consumes Confirm stdout. Its native/operator evidence is
// checkpointed before Prepare can publish any activation intent.
func (r *MigrationRollout) stepHashiCorpInitializationTransition(ctx context.Context, state *migrationRolloutState, ops migrationInitializationTransitionIO) (bool, error) {
	if state == nil || state.HashiCorpInitializationTransition == nil || ops.WriteState == nil || ops.PublishFile == nil || (ops.ResumeServing == nil && ops.ResumeServingWithMemberCheck == nil) {
		return false, ErrMigrationRolloutState
	}
	if ctx == nil {
		return false, ErrMigrationRolloutState
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	chain, err := r.initializationTransitionBase(ctx, *state)
	if err != nil {
		return false, err
	}
	// A target proof and a release-pending resume are still inside the source
	// fencing window. Re-read the consensus-owned fence immediately before
	// state8 can publish activation or resume serving; immutable evidence files
	// alone cannot detect a source-side clear after StartAttempted. Once serving
	// has been durably committed, the target proof is the new recovery boundary.
	if (state.Phase == migrationRolloutPhaseTarget || state.Phase == migrationRolloutPhaseReleasePending) && sourceRequiresDurableFence(chain.Authority.Source.Engine) {
		if err := r.validateCurrentSourceFence(*state, chain.Authority.Source); err != nil {
			return false, err
		}
	}
	c, tr := r.cfg.HashiCorpInitializationTransition, state.HashiCorpInitializationTransition
	if state.Phase == migrationRolloutPhaseReleasePending || state.Phase == migrationRolloutPhaseServe {
		if err := r.loadInitializationTransitionIntent(ctx, *state, &chain, true); err != nil {
			return false, err
		}
		if err := r.loadInitializationTransitionProof(ctx, *state, &chain, true); err != nil {
			return false, err
		}
		if err := r.loadInitializationTransitionPlan(ctx, *state, &chain, true); err != nil {
			return false, err
		}
		if state.Phase == migrationRolloutPhaseServe {
			if err := r.validateInitializationTransitionServing(ctx, *state, chain); err != nil {
				return false, err
			}
			return true, nil
		}
		// A release-pending retry is still before the serving grant. Re-read
		// the immutable materialization marker and the opened target state now;
		// the transition proof's earlier inventory cannot cover a later raft.db
		// or snapshot mutation. Never invoke ResumeServing on a changed target.
		if err := r.validateHashiCorpMaterializationBeforeTargetReadback(*state, chain.Authority); err != nil {
			return false, err
		}
		// The activation proof is the authorized logical application cut. The
		// original completed inventory remains the immutable identity/bootstrap/
		// snapshot baseline; recomputation binds the current status cut and raw
		// Raft-store progress to the exact persisted proof before any grant.
		if err := r.validateActivationReadbackEvidence(ctx, *state, chain); err != nil {
			return false, err
		}
		var result cm.HashiCorpFirstStartServingReleaseResult
		if ops.ResumeServingWithMemberCheck != nil {
			var check cm.HashiCorpFirstStartServingReleaseMemberCheck
			if sourceRequiresDurableFence(chain.Authority.Source.Engine) {
				check = func(_ context.Context, _ cm.HashiCorpFirstStartServingReleasePlan, _ cm.HashiCorpFirstStartServingReleaseMember) error {
					return r.validateCurrentSourceFence(*state, chain.Authority.Source)
				}
			}
			result, err = ops.ResumeServingWithMemberCheck(ctx, c.ServingReleasePlanPath, r.cfg.HashiCorpAuthorityDestinationDirectories, check)
		} else {
			result, err = ops.ResumeServing(ctx, c.ServingReleasePlanPath, r.cfg.HashiCorpAuthorityDestinationDirectories)
		}
		if err != nil {
			return false, err
		}
		if !result.Complete || result.PlanSHA256 != chain.Plan.SHA256 || result.Members != len(chain.Target.Members) {
			return false, ErrMigrationRolloutState
		}
		if err := r.validateInitializationTransitionServing(ctx, *state, chain); err != nil {
			return false, err
		}
		proof := MigrationTargetProof{AuthorityService: state.AuthorityService, Format: migrationProofFormat, FormatVersion: migrationInitializationTransitionProofVersion, MigrationID: state.MigrationID, AuthorityMigrationID: state.AuthorityMigrationID, NativeMigrationID: state.NativeMigrationID, Destination: state.Destination, TargetIdentity: tr.CompletionNodeID, TargetStateInventorySHA256: chain.Intent.CompletedInventorySHA256, Evidence: *tr.Evidence, HashiCorpActivationIntentSHA256: tr.ActivationIntentSHA256, HashiCorpInitializationTransitionSHA256: tr.ProofSHA256, HashiCorpServingReleasePlanSHA256: tr.ServingReleasePlanSHA256}
		raw, err := json.Marshal(proof)
		if err != nil {
			return false, err
		}
		state.Proof, state.ProofSHA256, state.Phase = proof, migrationTransitionSHA(raw), migrationRolloutPhaseServe
		if err := writeMigrationInitializationTransitionState(ctx, ops, r.cfg.StatePath, *state); err != nil {
			return false, err
		}
		return true, nil
	}
	if state.Phase != migrationRolloutPhaseTarget {
		return false, ErrMigrationRolloutState
	}
	if tr.Evidence == nil {
		for _, path := range []string{c.ActivationIntentPath, c.ProofPath, migrationActivationReadbackPath(c.ProofPath), c.ServingReleasePlanPath, cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath)} {
			exists, err := migrationTransitionFileExists(path)
			if err != nil {
				return false, err
			}
			if exists {
				return false, fmt.Errorf("%w: initialization artifact precedes native evidence checkpoint", ErrMigrationRolloutState)
			}
		}
		if err := r.runCommand(ctx, *state, r.cfg.ConfirmCommand); err != nil {
			return false, err
		}
		if err := r.validateHashiCorpMaterializationBeforeTargetReadback(*state, chain.Authority); err != nil {
			return false, err
		}
		evidence, err := r.initializationTransitionEvidence(*state, chain.Authority.Source)
		if err != nil {
			return false, err
		}
		tr.Evidence = &evidence
		if err := writeMigrationInitializationTransitionState(ctx, ops, r.cfg.StatePath, *state); err != nil {
			return false, err
		}
	}
	exists, err := migrationTransitionFileExists(c.ActivationIntentPath)
	if err != nil {
		return false, err
	}
	if !exists {
		if tr.ActivationIntentSHA256 != "" || tr.ActivationReleased || tr.ProofSHA256 != "" || tr.ServingReleasePlanSHA256 != "" {
			return false, ErrMigrationRolloutState
		}
		// The original hold time is the only permitted release time.
		hold, holdExists, err := r.loadHashiCorpFirstStartHoldSet(r.cfg.HashiCorpAuthorityDestinationDirectories, *state, chain.Authority, chain.Target)
		if err != nil {
			return false, err
		}
		if !holdExists {
			return false, ErrMigrationRolloutState
		}
		releasedAt, err := time.Parse(time.RFC3339, hold.CreatedAt)
		if err != nil {
			return false, err
		}
		_, err = cm.PrepareHashiCorpFirstStartActivationTransition(ctx, c.ActivationIntentPath, cm.HashiCorpFirstStartActivationTransitionSpec{Authority: chain.Authority, Target: chain.Target, ReceiptPath: r.cfg.HashiCorpConversionReceiptPath, SeedInventoryPath: r.cfg.HashiCorpFirstStartSeedInventoryPath, RestoreBundlePath: r.cfg.HashiCorpFirstStartRestoreBundlePath, SourceImageDirectory: c.SourceImageDirectory, InventoryPath: r.cfg.HashiCorpTargetInventoryPath, AuthorityDirectories: r.cfg.HashiCorpAuthorityDestinationDirectories, StateDirectories: r.cfg.HashiCorpTargetStateDirectories, AuthorityService: state.AuthorityService, RolloutMigrationID: state.MigrationID, ReleaseAt: releasedAt})
		if err != nil {
			return false, err
		}
	}
	if err := r.loadInitializationTransitionIntent(ctx, *state, &chain, true); err != nil {
		return false, err
	}
	if tr.ActivationIntentSHA256 == "" {
		tr.ActivationIntentSHA256 = migrationTransitionSHA(chain.IntentRaw)
		if err := writeMigrationInitializationTransitionState(ctx, ops, r.cfg.StatePath, *state); err != nil {
			return false, err
		}
	}
	if !tr.ActivationReleased {
		for _, path := range []string{c.ProofPath, migrationActivationReadbackPath(c.ProofPath), c.ServingReleasePlanPath, cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath)} {
			exists, err := migrationTransitionFileExists(path)
			if err != nil {
				return false, err
			}
			if exists {
				return false, fmt.Errorf("%w: future initialization record precedes activation checkpoint", ErrMigrationRolloutState)
			}
		}
		result, err := cm.ResumeHashiCorpFirstStartActivationTransition(ctx, c.ActivationIntentPath, r.cfg.HashiCorpAuthorityDestinationDirectories, r.cfg.HashiCorpTargetStateDirectories)
		if err != nil {
			return false, err
		}
		if !result.ActivationReleased || result.IntentSHA256 != chain.Intent.SHA256 || result.Members != len(chain.Target.Members) {
			return false, ErrMigrationRolloutState
		}
		if err := r.waitHashiCorpFirstStartActivation(ctx, r.cfg.HashiCorpAuthorityDestinationDirectories); err != nil {
			return false, err
		}
		if err := r.validateInitializationTransitionIntentFiles(ctx, *state, chain, true); err != nil {
			return false, err
		}
		tr.ActivationReleased = true
		if err := writeMigrationInitializationTransitionState(ctx, ops, r.cfg.StatePath, *state); err != nil {
			return false, err
		}
		return false, nil
	}
	// Load visible original proof and plan before considering any RPC. A
	// recovery after partial grants never asks for a fresh no-attempt capture.
	if err := r.loadInitializationTransitionProof(ctx, *state, &chain, false); err != nil {
		return false, err
	}
	planExists, err := migrationTransitionFileExists(c.ServingReleasePlanPath)
	if err != nil {
		return false, err
	}
	if planExists && tr.ProofSHA256 == "" {
		return false, fmt.Errorf("%w: serving plan precedes proof checkpoint", ErrMigrationRolloutState)
	}
	completeExists, err := migrationTransitionFileExists(cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath))
	if err != nil {
		return false, err
	}
	if completeExists && !planExists {
		return false, ErrMigrationRolloutState
	}
	if len(chain.ProofRaw) == 0 {
		if planExists || tr.ProofSHA256 != "" || tr.ServingReleasePlanSHA256 != "" {
			return false, ErrMigrationRolloutState
		}
		artifacts, err := r.initializationTransitionCollectorArtifacts(ctx, chain)
		if err != nil {
			return false, err
		}
		leader, err := r.initializationTransitionLeaderHint(ctx, chain.Target)
		if err != nil {
			return false, err
		}
		captureCtx, cancel := context.WithTimeout(ctx, r.cfg.OperationTimeout)
		whole, err := cm.CollectHashiCorpInitializationTransition(captureCtx, cm.HashiCorpInitializationTransitionSpec{Version: cm.HashiCorpInitializationTransitionProtocolVersion, AuthorityService: state.AuthorityService, RolloutMigrationID: state.MigrationID, SourceImage: chain.Source, LeaderNodeID: leader, Artifacts: artifacts, AuthorityDirectories: r.cfg.HashiCorpAuthorityDestinationDirectories, Endpoints: c.Endpoints, RPC: c.RPC, Limits: raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes}})
		cancel()
		if err != nil {
			return false, err
		}
		raw, err := cm.MarshalHashiCorpInitializationTransitionProofSet(whole)
		if err != nil {
			return false, err
		}
		if err := ops.PublishFile(ctx, c.ProofPath, raw, cm.MaxHashiCorpInitializationTransitionProofBytes); err != nil {
			return false, err
		}
		if err := r.loadInitializationTransitionProof(ctx, *state, &chain, true); err != nil {
			return false, err
		}
	}
	if err := ops.PublishFile(ctx, c.ProofPath, chain.ProofRaw, cm.MaxHashiCorpInitializationTransitionProofBytes); err != nil {
		return false, err
	}
	if tr.ProofSHA256 == "" {
		tr.ProofSHA256 = migrationTransitionSHA(chain.ProofRaw)
		if err := writeMigrationInitializationTransitionState(ctx, ops, r.cfg.StatePath, *state); err != nil {
			return false, err
		}
	}
	if err := r.ensureActivationReadbackEvidence(ctx, *state, chain, !planExists, ops); err != nil {
		return false, err
	}
	if planExists {
		if err := r.loadInitializationTransitionPlan(ctx, *state, &chain, false); err != nil {
			return false, err
		}
	} else {
		if tr.ServingReleasePlanSHA256 != "" {
			return false, ErrMigrationRolloutState
		}
		completion := chain.Proof.LeaderNodeID
		completionDirectory := r.cfg.HashiCorpAuthorityDestinationDirectories[completion]
		if completionDirectory == "" {
			return false, ErrMigrationRolloutState
		}
		// Time is selected only for a genuinely absent plan. A visible plan
		// always supplies its original time and original completion member.
		plan, err := cm.PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(ctx, c.ServingReleasePlanPath, r.cfg.HashiCorpAuthorityDestinationDirectories, state.AuthorityService, completionDirectory, chain.ProofRaw, time.Now().UTC().Truncate(time.Second))
		if err != nil {
			return false, err
		}
		chain.Plan = plan
		if err := r.loadInitializationTransitionPlan(ctx, *state, &chain, true); err != nil {
			return false, err
		}
	}
	// Exact existing-plan durability repair uses its original timestamp and
	// completion, including the visible-plan/state-write failure window.
	originalAt, err := time.Parse(time.RFC3339, chain.Plan.AuthorizedAt)
	if err != nil {
		return false, err
	}
	repaired, err := cm.PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(ctx, c.ServingReleasePlanPath, r.cfg.HashiCorpAuthorityDestinationDirectories, state.AuthorityService, chain.Plan.CompletionDirectory, chain.ProofRaw, originalAt)
	if err != nil {
		return false, err
	}
	if repaired.SHA256 != chain.Plan.SHA256 {
		return false, ErrMigrationRolloutState
	}
	tr.ServingReleasePlanSHA256, tr.AuthorizedAt, tr.CompletionNodeID = chain.Plan.SHA256, chain.Plan.AuthorizedAt, chain.Plan.CompletionNodeID
	state.Phase = migrationRolloutPhaseReleasePending
	if err := writeMigrationInitializationTransitionState(ctx, ops, r.cfg.StatePath, *state); err != nil {
		return false, err
	}
	return false, nil
}

func (r *MigrationRollout) initializationTransitionEvidence(state migrationRolloutState, source cm.MigrationCut) (MigrationEvidenceDigests, error) {
	var evidence MigrationEvidenceDigests
	fields := []struct {
		path   string
		digest *string
	}{{r.cfg.NativeDrainEvidencePath, &evidence.NativeDrain}}
	if state.AuthorityService == "meta" {
		fields = append(fields, struct {
			path   string
			digest *string
		}{r.cfg.MetaQuiesceEvidencePath, &evidence.MetaQuiesce})
	} else {
		fields = append(fields, struct {
			path   string
			digest *string
		}{r.cfg.AuthQuiesceEvidencePath, &evidence.AuthQuiesce})
	}
	for _, field := range fields {
		raw, err := readMigrationEvidenceFile(field.path)
		if err != nil {
			return MigrationEvidenceDigests{}, err
		}
		*field.digest = migrationTransitionSHA(raw)
	}
	if err := r.validateEvidenceFiles(state, migrationRolloutPhaseTarget, source, evidence); err != nil {
		return MigrationEvidenceDigests{}, err
	}
	return evidence, nil
}

func (r *MigrationRollout) loadInitializationTransitionIntent(ctx context.Context, state migrationRolloutState, chain *migrationInitializationTransitionChain, required bool) error {
	c, tr := r.cfg.HashiCorpInitializationTransition, state.HashiCorpInitializationTransition
	raw, err := readMigrationBoundedFile(c.ActivationIntentPath, cm.MaxHashiCorpFirstStartActivationTransitionBytes)
	if errors.Is(err, os.ErrNotExist) && !required && tr.ActivationIntentSHA256 == "" {
		return nil
	}
	if err != nil {
		return err
	}
	intent, err := cm.DecodeHashiCorpFirstStartActivationTransitionIntent(raw)
	if err != nil {
		return err
	}
	if tr.ActivationIntentSHA256 != "" && migrationTransitionSHA(raw) != tr.ActivationIntentSHA256 {
		return ErrMigrationRolloutState
	}
	if tr.Evidence == nil || intent.AuthorityService != state.AuthorityService || intent.RolloutMigrationID != state.MigrationID || intent.ReceiptPath != r.cfg.HashiCorpConversionReceiptPath || intent.SeedInventoryPath != r.cfg.HashiCorpFirstStartSeedInventoryPath || intent.RestoreBundlePath != r.cfg.HashiCorpFirstStartRestoreBundlePath || intent.SourceImageDirectory != c.SourceImageDirectory || intent.InventoryPath != r.cfg.HashiCorpTargetInventoryPath || !migrationTransitionSame(intent.AuthorityDirectories, r.cfg.HashiCorpAuthorityDestinationDirectories) || !migrationTransitionSame(intent.StateDirectories, r.cfg.HashiCorpTargetStateDirectories) || intent.SourceImageSHA256 != cm.AuthoritySnapshotImageSHA256(chain.Source) {
		return ErrMigrationRolloutState
	}
	aRaw, err := json.Marshal(chain.Authority)
	if err != nil {
		return err
	}
	tRaw, err := json.Marshal(chain.Target)
	if err != nil {
		return err
	}
	if !bytes.Equal(intent.Artifacts.AuthorityMigration, aRaw) || !bytes.Equal(intent.Artifacts.TargetManifest, tRaw) {
		return ErrMigrationRolloutState
	}
	chain.Intent, chain.IntentRaw = intent, raw
	return r.validateInitializationTransitionIntentFiles(ctx, state, *chain, tr.ActivationReleased)
}

func migrationTransitionExpect(ctx context.Context, path string, want []byte, optional bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateMigrationRolloutPath("fixed initialization artifact", path); err != nil {
		return err
	}
	got, err := readMigrationBoundedFile(path, int64(len(want))+1)
	if errors.Is(err, os.ErrNotExist) && optional {
		return nil
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("%w: fixed initialization artifact drift", ErrMigrationRolloutState)
	}
	return ctx.Err()
}

func (r *MigrationRollout) validateInitializationTransitionIntentFiles(ctx context.Context, state migrationRolloutState, chain migrationInitializationTransitionChain, released bool) error {
	intent := chain.Intent
	if err := cm.ValidateHashiCorpAuthorityRuntimeRootSet(chain.Target, chain.Authority, intent.AuthorityDirectories, intent.StateDirectories); err != nil {
		return err
	}
	for _, item := range []struct {
		path string
		raw  []byte
	}{{intent.ReceiptPath, intent.Artifacts.Receipt}, {intent.SeedInventoryPath, intent.Artifacts.SeedInventory}, {intent.RestoreBundlePath, intent.Artifacts.RestoreBundle}, {cm.AuthoritySnapshotImageArtifactPath(intent.SourceImageDirectory), intent.SourceImageArtifactBytes}} {
		if err := migrationTransitionExpect(ctx, item.path, item.raw, false); err != nil {
			return err
		}
	}
	if err := migrationTransitionExpect(ctx, intent.InventoryPath, intent.Artifacts.CompletedInventory, !released); err != nil {
		return err
	}
	completeFound := false
	for _, id := range migrationTransitionIDs(intent.AuthorityDirectories) {
		root, raft := intent.AuthorityDirectories[id], intent.StateDirectories[id]
		ma := intent.Artifacts.Members[id]
		for _, item := range []struct {
			path string
			raw  []byte
		}{{filepath.Join(root, "authority-migration.json"), intent.Artifacts.AuthorityMigration}, {cm.HashiCorpTargetManifestPath(root), intent.Artifacts.TargetManifest}, {cm.HashiCorpFirstStartRestorePath(root), ma.Sidecar}, {cm.HashiCorpFirstStartActivationHoldPath(root), intent.Artifacts.ActivationHold}, {cm.HashiCorpFirstStartServingHoldPath(root), ma.ServingHold}, {cm.HashiCorpFirstStartServingHistoryOriginPath(root), ma.ServingHistoryOrigin}, {filepath.Join(raft, "engine-identity.json"), ma.EngineIdentity}, {filepath.Join(raft, "bootstrap-state.json"), ma.BootstrapState}} {
			if err := migrationTransitionExpect(ctx, item.path, item.raw, false); err != nil {
				return err
			}
		}
		for _, item := range []struct {
			path string
			raw  []byte
		}{{cm.AuthorityConversionReceiptPath(root), intent.Artifacts.Receipt}, {cm.AuthorityConversionInventoryPath(root), intent.Artifacts.CompletedInventory}, {cm.HashiCorpFirstStartActivationReleasePath(root), intent.Artifacts.ActivationRelease}} {
			if err := migrationTransitionExpect(ctx, item.path, item.raw, !released); err != nil {
				return err
			}
		}
		complete, err := cm.HashiCorpFirstStartActivationCompleted(root)
		if err != nil {
			return err
		}
		completeFound = completeFound || complete
		// Read-only history checks permit real already-granted business and
		// do not require that the historical no-attempt window still exists.
		if _, err := cm.ReadHashiCorpFirstStartServingHistory(ctx, root, id, state.AuthorityService); err != nil {
			return err
		}
	}
	if released && !completeFound {
		return fmt.Errorf("%w: activation checkpoint has no original Complete", ErrMigrationRolloutState)
	}
	return ctx.Err()
}

func (r *MigrationRollout) initializationTransitionCollectorArtifacts(ctx context.Context, chain migrationInitializationTransitionChain) (cm.HashiCorpInitializationTransitionArtifacts, error) {
	artifacts := chain.Intent.Artifacts
	artifacts.Members = make(map[string]cm.HashiCorpInitializationTransitionMemberArtifacts, len(chain.Intent.Artifacts.Members))
	for _, id := range migrationTransitionIDs(chain.Intent.AuthorityDirectories) {
		member := chain.Intent.Artifacts.Members[id]
		raw, err := readMigrationBoundedFile(cm.HashiCorpFirstStartActivationCompletePath(chain.Intent.AuthorityDirectories[id]), 64<<10)
		if err == nil {
			member.Complete = raw
		} else if !errors.Is(err, os.ErrNotExist) {
			return cm.HashiCorpInitializationTransitionArtifacts{}, err
		}
		artifacts.Members[id] = member
	}
	if err := ctx.Err(); err != nil {
		return cm.HashiCorpInitializationTransitionArtifacts{}, err
	}
	return artifacts, nil
}

func (r *MigrationRollout) loadInitializationTransitionProof(ctx context.Context, state migrationRolloutState, chain *migrationInitializationTransitionChain, required bool) error {
	c, tr := r.cfg.HashiCorpInitializationTransition, state.HashiCorpInitializationTransition
	raw, err := readMigrationBoundedFile(c.ProofPath, cm.MaxHashiCorpInitializationTransitionProofBytes)
	if errors.Is(err, os.ErrNotExist) && !required && tr.ProofSHA256 == "" {
		return nil
	}
	if err != nil {
		return err
	}
	if !tr.ActivationReleased {
		return ErrMigrationRolloutState
	}
	if tr.ProofSHA256 != "" && tr.ProofSHA256 != migrationTransitionSHA(raw) {
		return ErrMigrationRolloutState
	}
	proof, err := cm.DecodeHashiCorpInitializationTransitionProofSet(raw)
	if err != nil {
		return err
	}
	if err := cm.ValidateHashiCorpInitializationTransitionProofSet(proof, chain.Source); err != nil {
		return err
	}
	if proof.AuthorityService != state.AuthorityService || proof.RolloutMigrationID != state.MigrationID || proof.TargetDigest != state.HashiCorpTargetDigest || proof.SourceImageSHA256 != chain.Intent.SourceImageSHA256 {
		return ErrMigrationRolloutState
	}
	original := chain.Intent.Artifacts
	got := proof.Artifacts
	if len(got.Members) != len(original.Members) {
		return ErrMigrationRolloutState
	}
	for id, member := range got.Members {
		prior, ok := original.Members[id]
		if !ok {
			return ErrMigrationRolloutState
		}
		complete := member.Complete
		member.Complete = nil
		if !migrationTransitionSame(member, prior) {
			return ErrMigrationRolloutState
		}
		if len(complete) > 0 {
			if err := migrationTransitionExpect(ctx, cm.HashiCorpFirstStartActivationCompletePath(chain.Intent.AuthorityDirectories[id]), complete, false); err != nil {
				return err
			}
		}
	}
	got.Members = original.Members
	if !migrationTransitionSame(got, original) {
		return ErrMigrationRolloutState
	}
	completion, ok := proof.Artifacts.Members[proof.LeaderNodeID]
	if !ok || len(completion.Complete) == 0 {
		return ErrMigrationRolloutState
	}
	chain.Proof, chain.ProofRaw = proof, raw
	return ctx.Err()
}

func (r *MigrationRollout) loadInitializationTransitionPlan(ctx context.Context, state migrationRolloutState, chain *migrationInitializationTransitionChain, required bool) error {
	c, tr := r.cfg.HashiCorpInitializationTransition, state.HashiCorpInitializationTransition
	raw, err := readMigrationBoundedFile(c.ServingReleasePlanPath, cm.MaxHashiCorpFirstStartServingReleasePlanBytes)
	if errors.Is(err, os.ErrNotExist) && !required && tr.ServingReleasePlanSHA256 == "" {
		return nil
	}
	if err != nil {
		return err
	}
	plan, err := cm.LoadHashiCorpFirstStartServingReleasePlan(c.ServingReleasePlanPath)
	if err != nil {
		return err
	}
	canonical, err := cm.MarshalHashiCorpFirstStartServingReleasePlan(plan)
	if err != nil {
		return err
	}
	if !bytes.Equal(canonical, raw) {
		return ErrMigrationRolloutState
	}
	if tr.ServingReleasePlanSHA256 != "" && (tr.ServingReleasePlanSHA256 != plan.SHA256 || tr.AuthorizedAt != plan.AuthorizedAt || tr.CompletionNodeID != plan.CompletionNodeID) {
		return ErrMigrationRolloutState
	}
	if plan.AuthorityService != state.AuthorityService || plan.TargetMigrationID != state.HashiCorpTargetID || plan.TargetDigest != state.HashiCorpTargetDigest || plan.ActivationHoldSHA256 != migrationTransitionSHA(chain.Intent.Artifacts.ActivationHold) || plan.ActivationReleaseSHA256 != migrationTransitionSHA(chain.Intent.Artifacts.ActivationRelease) || plan.CompletedInventorySHA256 != chain.Intent.CompletedInventorySHA256 || plan.ProofSHA256 != migrationTransitionSHA(chain.ProofRaw) || !bytes.Equal(plan.ProofBytes, chain.ProofRaw) || plan.CompletionNodeID != chain.Proof.LeaderNodeID || plan.CompletionDirectory != chain.Intent.AuthorityDirectories[chain.Proof.LeaderNodeID] || len(plan.Members) != len(chain.Target.Members) {
		return ErrMigrationRolloutState
	}
	completionRaw, err := json.Marshal(plan.Completion)
	if err != nil {
		return err
	}
	if !bytes.Equal(completionRaw, chain.Proof.Artifacts.Members[plan.CompletionNodeID].Complete) {
		return ErrMigrationRolloutState
	}
	for _, member := range plan.Members {
		if member.Directory != chain.Intent.AuthorityDirectories[member.NodeID] || member.Directory == "" {
			return ErrMigrationRolloutState
		}
		var auth cm.HashiCorpFirstStartServingAuthorization
		if err := migrationTransitionCanonical(member.AuthorizationBytes, &auth); err != nil {
			return err
		}
		if auth.NodeID != member.NodeID || auth.AuthorityService != state.AuthorityService || auth.TransitionProofSetSHA256 != plan.ProofSHA256 || auth.CompletionNodeID != plan.CompletionNodeID || auth.Completion != plan.Completion || auth.AuthorizedAt != plan.AuthorizedAt || auth.CompletedInventorySHA256 != plan.CompletedInventorySHA256 || auth.ActivationReleaseSHA256 != plan.ActivationReleaseSHA256 {
			return ErrMigrationRolloutState
		}
		// Absence is valid while pending; an existing grant must be exact.
		if err := migrationTransitionExpect(ctx, cm.HashiCorpFirstStartServingAuthorizationPath(member.Directory), member.AuthorizationBytes, true); err != nil {
			return err
		}
		if _, err := cm.ReadHashiCorpFirstStartServingHistory(ctx, member.Directory, member.NodeID, state.AuthorityService); err != nil {
			return err
		}
	}
	chain.Plan = plan
	return ctx.Err()
}

func (r *MigrationRollout) validateInitializationTransitionServing(ctx context.Context, state migrationRolloutState, chain migrationInitializationTransitionChain) error {
	c := r.cfg.HashiCorpInitializationTransition
	raw, err := readMigrationBoundedFile(cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath), 64<<10)
	if err != nil {
		return err
	}
	complete := struct {
		Format        string `json:"format"`
		FormatVersion uint32 `json:"format_version"`
		PlanSHA256    string `json:"plan_sha256"`
	}{}
	if err := migrationTransitionCanonical(raw, &complete); err != nil {
		return err
	}
	if complete.Format != "compactfs-hashicorp-first-start-serving-release-complete" || complete.FormatVersion != 1 || complete.PlanSHA256 != chain.Plan.SHA256 {
		return ErrMigrationRolloutState
	}
	for _, member := range chain.Plan.Members {
		if err := migrationTransitionExpect(ctx, cm.HashiCorpFirstStartServingAuthorizationPath(member.Directory), member.AuthorizationBytes, false); err != nil {
			return err
		}
		gate, err := cm.NewHashiCorpFirstStartServingGate(member.Directory, member.NodeID, state.AuthorityService)
		if err != nil {
			return err
		}
		if err := gate.Check(ctx); err != nil {
			return err
		}
		history, err := cm.ReadHashiCorpFirstStartServingHistory(ctx, member.Directory, member.NodeID, state.AuthorityService)
		if err != nil {
			return err
		}
		if !history.AuthorizationAttempted || !history.Granted {
			return ErrMigrationRolloutState
		}
	}
	if state.Phase == migrationRolloutPhaseServe {
		if err := validateMigrationInitializationTransitionProof(state.Proof, state); err != nil {
			return err
		}
		if state.Proof.TargetStateInventorySHA256 != chain.Intent.CompletedInventorySHA256 {
			return ErrMigrationRolloutState
		}
	}
	return ctx.Err()
}

// Status is a selection hint only. The one direct authenticated whole
// collection still revalidates the current owner and the same leader twice.
// The hint first reads every fixed target member and checks that the samples
// describe one coherent HashiCorp term/leader. A single leader response is
// insufficient: it could be paired with a stale or split follower set.
func (r *MigrationRollout) initializationTransitionLeaderHint(ctx context.Context, target cm.HashiCorpTargetManifest) (string, error) {
	c := r.cfg.HashiCorpInitializationTransition
	hintCtx, cancel := context.WithTimeout(ctx, r.cfg.OperationTimeout)
	defer cancel()
	var failures []error
	statuses := make(map[string]cm.Status, len(target.Members))
	type statusResult struct {
		member cm.HashiCorpTargetMember
		status cm.Status
		err    error
	}
	results := make(chan statusResult, len(target.Members))
	for _, member := range target.Members {
		var endpoint string
		var err error
		if r.cfg.AuthorityService == "auth" {
			endpoint, err = AuthControlEndpoint(c.Endpoints[member.NodeID])
		} else {
			endpoint, err = ControlEndpoint(c.Endpoints[member.NodeID])
		}
		if err != nil {
			return "", err
		}
		go func(member cm.HashiCorpTargetMember, endpoint string) {
			status, err := initializationTransitionStatusRPC(hintCtx, endpoint, c.RPC)
			results <- statusResult{member: member, status: status, err: err}
		}(member, endpoint)
	}
	for range target.Members {
		result := <-results
		if result.err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", result.member.NodeID, result.err))
			continue
		}
		if err := validateInitializationTransitionLeaderStatus(result.status, target, result.member); err != nil {
			return "", err
		}
		statuses[result.member.NodeID] = result.status
	}
	if len(statuses) != len(target.Members) {
		return "", errors.Join(append([]error{fmt.Errorf("%w: incomplete initialization status readback", ErrMigrationRolloutProof)}, failures...)...)
	}
	return selectInitializationTransitionLeader(target, statuses)
}

func selectInitializationTransitionLeader(target cm.HashiCorpTargetManifest, statuses map[string]cm.Status) (string, error) {
	readbacks, err := cm.ValidateHashiCorpMemberStatusSetWithOptions(target, statuses, false, false)
	if err != nil {
		return "", fmt.Errorf("%w: initialization status set is not coherent: %v", ErrMigrationRolloutProof, err)
	}
	for _, readback := range readbacks {
		status := readback.Status
		if status.Role == cm.Leader && status.Ready && status.Active && status.VotingReady && !status.Pending {
			return readback.Member.NodeID, nil
		}
	}
	return "", fmt.Errorf("%w: no current initialization leader hint", ErrMigrationRolloutProof)
}

// initializationTransitionStatusRPC retries only the RPC's explicit
// unavailable result. The status request is read-only, so reconnecting for a
// bounded retry does not append a barrier or otherwise alter the transition.
func initializationTransitionStatusRPC(ctx context.Context, endpoint string, cfg cluster.RPCClientConfig) (cm.Status, error) {
	var zero cm.Status
	delay := 25 * time.Millisecond
	for attempt := uint32(1); attempt <= cm.HashiCorpInitializationTransitionMaxMemberAttempts; attempt++ {
		rpc, err := cluster.DialRPC(ctx, endpoint, cfg)
		if err == nil {
			var result cm.MigrationAdminResult
			callErr := rpc.Call(ctx, cm.MethodMigrationStatus, struct{}{}, &result)
			closeErr := rpc.Close()
			joinedErr := errors.Join(callErr, closeErr)
			if joinedErr == nil {
				return result.Status, nil
			} else {
				err = joinedErr
			}
		}
		var unavailable *cluster.RPCError
		if !errors.As(err, &unavailable) || unavailable.Code != cluster.CodeUnavailable || attempt == cm.HashiCorpInitializationTransitionMaxMemberAttempts {
			return zero, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-timer.C:
		}
		if delay < 250*time.Millisecond {
			delay *= 2
			if delay > 250*time.Millisecond {
				delay = 250 * time.Millisecond
			}
		}
	}
	return zero, ctx.Err()
}

func validateInitializationTransitionLeaderStatus(status cm.Status, target cm.HashiCorpTargetManifest, member cm.HashiCorpTargetMember) error {
	if status.ClusterID != target.ClusterID || status.NodeID != member.NodeID || status.PeerNodeID != member.PeerNodeID || status.Incarnation != member.Incarnation || status.Epoch != member.Epoch || status.Consensus != string(cm.EngineHashiCorpRaft) || status.Term == 0 || (status.Role != cm.Leader && status.Role != cm.Follower) {
		return fmt.Errorf("%w: initialization status identity or consensus differs from endpoint target", ErrMigrationRolloutProof)
	}
	return nil
}

func (r *MigrationRollout) validateInitializationTransitionStatus(ctx context.Context, state migrationRolloutState) error {
	if state.HashiCorpInitializationTransition == nil {
		return nil
	}
	// A durable started rollback retires the serving generation. Its
	// operator-visible status is the rollout state plus the started-rollback
	// checkpoint/proof chain; the abandoned initialization intent must not be
	// re-read from target roots that the rollback is expected to move into
	// quarantine (and may legitimately remove after hold ended). Keep the
	// pre-rollback gate strict: without HoldStarted every intent artifact is
	// still checked byte-for-byte against the opened target directories.
	if intent := state.StartedRollbackIntent; intent != nil && intent.HoldStarted {
		return nil
	}
	chain, err := r.initializationTransitionBase(ctx, state)
	if err != nil {
		return err
	}
	tr := state.HashiCorpInitializationTransition
	c := r.cfg.HashiCorpInitializationTransition
	for _, path := range []string{c.ProofPath, migrationActivationReadbackPath(c.ProofPath), c.ServingReleasePlanPath, cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath)} {
		visible, err := migrationTransitionFileExists(path)
		if err != nil {
			return err
		}
		if visible && !tr.ActivationReleased {
			return ErrMigrationRolloutState
		}
	}
	if tr.Evidence == nil {
		return r.rejectPreexistingInitializationTransition()
	}
	planVisible, err := migrationTransitionFileExists(c.ServingReleasePlanPath)
	if err != nil {
		return err
	}
	if planVisible && tr.ProofSHA256 == "" {
		return ErrMigrationRolloutState
	}
	completeVisible, err := migrationTransitionFileExists(cm.HashiCorpFirstStartServingReleaseCompletePath(c.ServingReleasePlanPath))
	if err != nil {
		return err
	}
	if completeVisible && !planVisible {
		return ErrMigrationRolloutState
	}
	if err := r.loadInitializationTransitionIntent(ctx, state, &chain, tr.ActivationIntentSHA256 != ""); err != nil {
		return err
	}
	if len(chain.IntentRaw) == 0 {
		return nil
	}
	if err := r.loadInitializationTransitionProof(ctx, state, &chain, tr.ProofSHA256 != ""); err != nil {
		return err
	}
	if len(chain.ProofRaw) == 0 {
		return nil
	}
	if err := r.loadInitializationTransitionPlan(ctx, state, &chain, tr.ServingReleasePlanSHA256 != ""); err != nil {
		return err
	}
	if state.Phase == migrationRolloutPhaseServe {
		return r.validateInitializationTransitionServing(ctx, state, chain)
	}
	return nil
}
