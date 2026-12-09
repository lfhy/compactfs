package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// startedRollbackTargetBinding resolves the immutable target manifest plus the
// optional operator started-rollback plan. When a plan is configured, every
// action re-derives the effective target from the exact live membership plan
// file and returns the widened per-member directory maps; otherwise it returns
// the original three-member target and configured maps unchanged.
type startedRollbackTargetBinding struct {
	Target       cm.HashiCorpTargetManifest
	Plan         *clusterruntime.HashiCorpStartedRollbackPlan
	Destinations map[string]string
	Quarantines  map[string]string
	States       map[string]string
}

func (c *migrationRolloutCommand) startedRollbackTargetBinding() (startedRollbackTargetBinding, error) {
	var binding startedRollbackTargetBinding
	source, err := cm.LoadHashiCorpTargetManifest(conf.ExpandUser(c.hashicorpTargetManifest))
	if err != nil {
		return binding, fmt.Errorf("started-rollback target manifest: %w", err)
	}
	binding.Target = source
	binding.Destinations, err = loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.hashicorpAuthorityDestinationDirs))
	if err != nil {
		return binding, fmt.Errorf("hashicorp-authority-destination-dirs: %w", err)
	}
	binding.Quarantines, err = loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.hashicorpAuthorityQuarantineDirs))
	if err != nil {
		return binding, fmt.Errorf("hashicorp-authority-quarantine-dirs: %w", err)
	}
	binding.States, err = loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.hashicorpTargetStateDirs))
	if err != nil {
		return binding, fmt.Errorf("hashicorp-target-state-dirs: %w", err)
	}
	if strings.TrimSpace(c.hashicorpStartedRollbackPlan) == "" {
		return binding, nil
	}
	if strings.TrimSpace(c.hashicorpMembershipPlan) == "" {
		return binding, errors.New("started-rollback plan requires --hashicorp-membership-plan")
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(conf.ExpandUser(c.hashicorpMembershipPlan))
	if err != nil {
		return binding, fmt.Errorf("hashicorp-membership-plan: %w", err)
	}
	if plan == nil {
		return binding, errors.New("hashicorp-membership-plan: file is missing")
	}
	planFileSHA, err := clusterruntime.HashiCorpMembershipPlanFileSHA256(conf.ExpandUser(c.hashicorpMembershipPlan))
	if err != nil {
		return binding, fmt.Errorf("hashicorp-membership-plan: %w", err)
	}
	value, err := clusterruntime.LoadHashiCorpStartedRollbackPlan(conf.ExpandUser(c.hashicorpStartedRollbackPlan), source, *plan)
	if err != nil {
		return binding, err
	}
	if value.MembershipPlanSHA256 != planFileSHA {
		return binding, errors.New("hashicorp-membership-plan: bytes differ from the started-rollback plan binding")
	}
	binding.Target = value.Target
	binding.Plan = &value
	binding.Destinations = value.DestinationDirectories
	binding.Quarantines = value.QuarantineDirectories
	binding.States = value.StateDirectories
	return binding, nil
}

type startedRollbackRuntimeDescriptor struct {
	Authority      startedRollbackAuthorityDescriptor                `json:"authority"`
	Members        map[string]startedRollbackMemberDescriptor        `json:"members"`
	ControlMembers map[string]startedRollbackControlMemberDescriptor `json:"control_members,omitempty"`
}

type startedRollbackAuthorityDescriptor struct {
	Endpoint    string `json:"endpoint"`
	AdminConfig string `json:"admin_config"`
}

// startedRollbackControlMemberDescriptor points one retained control copy at
// the control-only process started from it. Directory is the copied root the
// process opens; End requires it to equal the member destination recorded in
// the control manifest. Endpoints are the authenticated /v1/control paths.
type startedRollbackControlMemberDescriptor struct {
	Endpoint    string `json:"endpoint"`
	AdminConfig string `json:"admin_config"`
	Directory   string `json:"directory"`
}

type startedRollbackMemberDescriptor struct {
	Endpoint            string                        `json:"endpoint"`
	AdminConfig         string                        `json:"admin_config"`
	Request             cm.HashiCorpTargetStopRequest `json:"request"`
	CompletionDirectory string                        `json:"completion_directory"`
	CancelCommand       []string                      `json:"cancel_command"`
	WaitCommand         []string                      `json:"wait_command"`
}

type startedRollbackEndAction uint8

const (
	startedRollbackEndActive startedRollbackEndAction = iota + 1
	startedRollbackEndRecovered
)

// classifyStartedRollbackEndStatus distinguishes the active End path from a
// crash after Authority durably removed the exact token but before the local
// checkpoint was written. A token-absent result is accepted only when it
// still carries the exact immutable fence digest and migration identity.
func classifyStartedRollbackEndStatus(stage string, operation cm.MigrationOperation, status cm.MigrationAdminResult) (startedRollbackEndAction, error) {
	switch stage {
	case "quarantine_partial":
		if status.Operation != nil {
			if err := cm.ValidateMigrationOperationBeginResult(status, operation); err != nil {
				return 0, fmt.Errorf("started-rollback active Authority operation: %w", err)
			}
			return startedRollbackEndActive, nil
		}
	case "hold_ended":
	default:
		return 0, fmt.Errorf("unexpected started-rollback end stage %q", stage)
	}
	if err := cm.ValidateMigrationOperationEndResult(status, operation); err != nil {
		return 0, fmt.Errorf("started-rollback ended Authority operation: %w", err)
	}
	return startedRollbackEndRecovered, nil
}

func validateStartedRollbackEndQuarantineMembers(completed []string, proof clusterruntime.MigrationStartedRollbackProof) error {
	if proof.Target == nil {
		return errors.New("started-rollback end target proof is missing")
	}
	members := make(map[string]struct{}, len(proof.Target.Members))
	for _, member := range proof.Target.Members {
		members[member.MemberID] = struct{}{}
	}
	seen := make(map[string]struct{}, len(completed))
	for _, memberID := range completed {
		if _, duplicate := seen[memberID]; duplicate {
			return fmt.Errorf("started-rollback end checkpoint repeats member %q", memberID)
		}
		if _, ok := members[memberID]; !ok {
			return fmt.Errorf("started-rollback end checkpoint contains unknown member %q", memberID)
		}
		seen[memberID] = struct{}{}
	}
	if len(seen) != len(members) {
		return fmt.Errorf("started-rollback-end requires complete quarantine set; missing %d members", len(members)-len(seen))
	}
	return nil
}

func validateStartedRollbackEndCheckpoint(checkpoint clusterruntime.MigrationStartedRollbackCheckpoint, targetProof clusterruntime.MigrationStartedRollbackProof) error {
	if checkpoint.Stage != "quarantine_partial" && checkpoint.Stage != "hold_ended" && checkpoint.Stage != "closed" {
		return fmt.Errorf("started-rollback-end requires quarantine_partial, hold_ended or closed checkpoint, got %q", checkpoint.Stage)
	}
	targetDigest, err := clusterruntime.MigrationStartedRollbackProofSHA256(targetProof)
	if err != nil {
		return err
	}
	if checkpoint.ProofKind != "target_stop" || checkpoint.ProofSHA256 != targetDigest {
		return errors.New("started-rollback target proof does not match end checkpoint")
	}
	return validateStartedRollbackEndQuarantineMembers(checkpoint.CompletedMemberIDs, targetProof)
}

func (c *migrationRolloutCommand) validateStartedRollbackCLI() error {
	if c.action == "started-rollback-prepare" {
		return c.validateStartedRollbackPrepareCLI()
	}
	if c.action == "started-rollback-owner-proof" {
		return c.validateStartedRollbackOwnerProofCLI()
	}
	if c.action == "started-rollback-target-proof" {
		return c.validateStartedRollbackTargetProofCLI()
	}
	if c.action == "started-rollback-control" {
		return c.validateStartedRollbackControlCLI()
	}
	if c.action == "started-rollback-quarantine" {
		return c.validateStartedRollbackQuarantineCLI()
	}
	if c.action == "started-rollback-end" {
		return c.validateStartedRollbackEndCLI()
	}
	required := []struct {
		name  string
		value string
	}{
		{"state", c.statePath}, {"authority-source", c.authoritySource}, {"native-manifest", c.nativeManifest},
		{"native-destination", c.nativeDestination}, {"native-quarantine", c.nativeQuarantine},
		{"native-drain-evidence", c.nativeDrainEvidence}, {"hashicorp-target-manifest", c.hashicorpTargetManifest},
		{"hashicorp-target-inventory", c.hashicorpTargetInventory}, {"hashicorp-target-state-dirs", c.hashicorpTargetStateDirs},
		{"hashicorp-target-quarantine", c.hashicorpTargetQuarantine}, {"hashicorp-authority-destination-dirs", c.hashicorpAuthorityDestinationDirs},
		{"hashicorp-authority-quarantine-dirs", c.hashicorpAuthorityQuarantineDirs},
		{"started-rollback-checkpoint", c.startedRollbackCheckpoint}, {"started-rollback-owner-proof", c.startedRollbackOwnerProof},
		{"started-rollback-owner-evidence", c.startedRollbackOwnerEvidence}, {"started-rollback-owner-identity", c.startedRollbackOwnerIdentity},
		{"started-rollback-owner-incarnation", c.startedRollbackOwnerIncarnation},
		{"started-rollback-runtime", c.startedRollbackRuntime}, {"started-rollback-operation", c.startedRollbackOperation}, {"started-rollback-checkpoint", c.startedRollbackCheckpoint},
		{"started-rollback-completion-dirs", c.startedRollbackCompletionDirs}, {"started-rollback-intent-dirs", c.startedRollbackIntentDirs},
		{"started-rollback-target-identity", c.startedRollbackTargetIdentity}, {"started-rollback-pre-stop-frontier", c.startedRollbackPreStopFrontier},
	}
	for _, item := range required {
		name, value := item.name, item.value
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("started-rollback requires %s", name)
		}
	}
	if c.destinationEngine != string(cm.EngineHashiCorpRaft) || c.destinationVersion == 0 || c.timeout <= 0 {
		return errors.New("started-rollback requires HashiCorp destination and positive version/timeout")
	}
	if c.hashicorpConversionReceipt == "" {
		return errors.New("started-rollback requires the bound HashiCorp conversion receipt")
	}
	if c.authorityService != "meta" && c.authorityService != "auth" {
		return errors.New("started-rollback requires explicit Authority service meta or auth")
	}
	return nil
}

func (c *migrationRolloutCommand) validateStartedRollbackOwnerProofCLI() error {
	required := []struct {
		name  string
		value string
	}{
		{"state", c.statePath}, {"authority-source", c.authoritySource}, {"native-manifest", c.nativeManifest},
		{"native-destination", c.nativeDestination}, {"native-quarantine", c.nativeQuarantine}, {"native-drain-evidence", c.nativeDrainEvidence},
		{"hashicorp-target-manifest", c.hashicorpTargetManifest}, {"hashicorp-target-inventory", c.hashicorpTargetInventory}, {"hashicorp-target-state-dirs", c.hashicorpTargetStateDirs},
		{"hashicorp-target-quarantine", c.hashicorpTargetQuarantine}, {"hashicorp-authority-destination-dirs", c.hashicorpAuthorityDestinationDirs},
		{"hashicorp-authority-quarantine-dirs", c.hashicorpAuthorityQuarantineDirs}, {"hashicorp-conversion-receipt", c.hashicorpConversionReceipt},
		{"started-rollback-runtime", c.startedRollbackRuntime}, {"started-rollback-operation", c.startedRollbackOperation},
		{"started-rollback-checkpoint", c.startedRollbackCheckpoint},
		{"started-rollback-owner-proof", c.startedRollbackOwnerProof}, {"started-rollback-owner-evidence", c.startedRollbackOwnerEvidence},
		{"started-rollback-owner-identity", c.startedRollbackOwnerIdentity}, {"started-rollback-owner-incarnation", c.startedRollbackOwnerIncarnation},
	}
	for _, item := range required {
		if strings.TrimSpace(item.value) == "" {
			return fmt.Errorf("started-rollback-owner-proof requires %s", item.name)
		}
	}
	if c.destinationEngine != string(cm.EngineHashiCorpRaft) || c.destinationVersion == 0 || c.timeout <= 0 {
		return errors.New("started-rollback-owner-proof requires HashiCorp destination and positive version/timeout")
	}
	if c.authorityService != "meta" && c.authorityService != "auth" {
		return errors.New("started-rollback-owner-proof requires explicit Authority service meta or auth")
	}
	return nil
}

func (c *migrationRolloutCommand) validateStartedRollbackPrepareCLI() error {
	required := []struct {
		name  string
		value string
	}{
		{"state", c.statePath}, {"authority-source", c.authoritySource}, {"native-manifest", c.nativeManifest},
		{"native-destination", c.nativeDestination}, {"native-quarantine", c.nativeQuarantine}, {"native-drain-evidence", c.nativeDrainEvidence},
		{"hashicorp-target-manifest", c.hashicorpTargetManifest}, {"hashicorp-target-inventory", c.hashicorpTargetInventory}, {"hashicorp-target-state-dirs", c.hashicorpTargetStateDirs},
		{"hashicorp-target-quarantine", c.hashicorpTargetQuarantine}, {"hashicorp-authority-destination-dirs", c.hashicorpAuthorityDestinationDirs},
		{"hashicorp-authority-quarantine-dirs", c.hashicorpAuthorityQuarantineDirs}, {"hashicorp-conversion-receipt", c.hashicorpConversionReceipt},
		{"started-rollback-runtime", c.startedRollbackRuntime}, {"started-rollback-operation", c.startedRollbackOperation},
	}
	for _, item := range required {
		if strings.TrimSpace(item.value) == "" {
			return fmt.Errorf("started-rollback-prepare requires %s", item.name)
		}
	}
	if c.destinationEngine != string(cm.EngineHashiCorpRaft) || c.destinationVersion == 0 || c.timeout <= 0 {
		return errors.New("started-rollback-prepare requires HashiCorp destination and positive version/timeout")
	}
	if c.authorityService != "meta" && c.authorityService != "auth" {
		return errors.New("started-rollback-prepare requires explicit Authority service meta or auth")
	}
	return nil
}

func (c *migrationRolloutCommand) validateStartedRollbackTargetProofCLI() error {
	required := []struct {
		name  string
		value string
	}{
		{"state", c.statePath}, {"authority-source", c.authoritySource}, {"native-manifest", c.nativeManifest},
		{"native-destination", c.nativeDestination}, {"native-quarantine", c.nativeQuarantine}, {"native-drain-evidence", c.nativeDrainEvidence},
		{"hashicorp-target-manifest", c.hashicorpTargetManifest}, {"hashicorp-target-inventory", c.hashicorpTargetInventory}, {"hashicorp-target-state-dirs", c.hashicorpTargetStateDirs},
		{"hashicorp-target-quarantine", c.hashicorpTargetQuarantine}, {"hashicorp-authority-destination-dirs", c.hashicorpAuthorityDestinationDirs},
		{"hashicorp-authority-quarantine-dirs", c.hashicorpAuthorityQuarantineDirs}, {"hashicorp-conversion-receipt", c.hashicorpConversionReceipt},
		{"started-rollback-runtime", c.startedRollbackRuntime}, {"started-rollback-operation", c.startedRollbackOperation}, {"started-rollback-checkpoint", c.startedRollbackCheckpoint},
		{"started-rollback-owner-proof", c.startedRollbackOwnerProof}, {"started-rollback-target-proof", c.startedRollbackTargetProof},
		{"started-rollback-completion-dirs", c.startedRollbackCompletionDirs}, {"started-rollback-intent-dirs", c.startedRollbackIntentDirs},
		{"started-rollback-target-identity", c.startedRollbackTargetIdentity}, {"started-rollback-pre-stop-frontier", c.startedRollbackPreStopFrontier},
	}
	for _, item := range required {
		if strings.TrimSpace(item.value) == "" {
			return fmt.Errorf("started-rollback-target-proof requires %s", item.name)
		}
	}
	if c.destinationEngine != string(cm.EngineHashiCorpRaft) || c.destinationVersion == 0 || c.timeout <= 0 {
		return errors.New("started-rollback-target-proof requires HashiCorp destination and positive version/timeout")
	}
	if c.authorityService != "meta" && c.authorityService != "auth" {
		return errors.New("started-rollback-target-proof requires explicit Authority service meta or auth")
	}
	return nil
}

func (c *migrationRolloutCommand) validateStartedRollbackControlCLI() error {
	required := []struct {
		name  string
		value string
	}{
		{"state", c.statePath}, {"authority-source", c.authoritySource}, {"native-manifest", c.nativeManifest},
		{"native-destination", c.nativeDestination}, {"native-quarantine", c.nativeQuarantine}, {"native-drain-evidence", c.nativeDrainEvidence},
		{"hashicorp-target-manifest", c.hashicorpTargetManifest}, {"hashicorp-target-inventory", c.hashicorpTargetInventory}, {"hashicorp-target-state-dirs", c.hashicorpTargetStateDirs},
		{"hashicorp-target-quarantine", c.hashicorpTargetQuarantine}, {"hashicorp-authority-destination-dirs", c.hashicorpAuthorityDestinationDirs},
		{"hashicorp-authority-quarantine-dirs", c.hashicorpAuthorityQuarantineDirs}, {"hashicorp-conversion-receipt", c.hashicorpConversionReceipt},
		{"started-rollback-runtime", c.startedRollbackRuntime}, {"started-rollback-operation", c.startedRollbackOperation}, {"started-rollback-checkpoint", c.startedRollbackCheckpoint},
		{"started-rollback-target-proof", c.startedRollbackTargetProof},
		{"started-rollback-completion-dirs", c.startedRollbackCompletionDirs}, {"started-rollback-intent-dirs", c.startedRollbackIntentDirs},
		{"started-rollback-control-dirs", c.startedRollbackControlDirs}, {"started-rollback-control-manifest", c.startedRollbackControlManifest},
	}
	for _, item := range required {
		if strings.TrimSpace(item.value) == "" {
			return fmt.Errorf("started-rollback-control requires %s", item.name)
		}
	}
	if c.destinationEngine != string(cm.EngineHashiCorpRaft) || c.destinationVersion == 0 || c.timeout <= 0 {
		return errors.New("started-rollback-control requires HashiCorp destination and positive version/timeout")
	}
	if c.authorityService != "meta" && c.authorityService != "auth" {
		return errors.New("started-rollback-control requires explicit Authority service meta or auth")
	}
	return nil
}

func (c *migrationRolloutCommand) validateStartedRollbackQuarantineCLI() error {
	required := []struct {
		name  string
		value string
	}{
		{"state", c.statePath}, {"authority-source", c.authoritySource}, {"native-manifest", c.nativeManifest},
		{"native-destination", c.nativeDestination}, {"native-quarantine", c.nativeQuarantine}, {"native-drain-evidence", c.nativeDrainEvidence},
		{"hashicorp-target-manifest", c.hashicorpTargetManifest}, {"hashicorp-target-inventory", c.hashicorpTargetInventory}, {"hashicorp-target-state-dirs", c.hashicorpTargetStateDirs},
		{"hashicorp-target-quarantine", c.hashicorpTargetQuarantine}, {"hashicorp-authority-destination-dirs", c.hashicorpAuthorityDestinationDirs},
		{"hashicorp-authority-quarantine-dirs", c.hashicorpAuthorityQuarantineDirs}, {"hashicorp-conversion-receipt", c.hashicorpConversionReceipt},
		{"started-rollback-runtime", c.startedRollbackRuntime}, {"started-rollback-operation", c.startedRollbackOperation}, {"started-rollback-checkpoint", c.startedRollbackCheckpoint},
		{"started-rollback-target-proof", c.startedRollbackTargetProof},
	}
	for _, item := range required {
		if strings.TrimSpace(item.value) == "" {
			return fmt.Errorf("started-rollback-quarantine requires %s", item.name)
		}
	}
	if c.destinationEngine != string(cm.EngineHashiCorpRaft) || c.destinationVersion == 0 || c.timeout <= 0 {
		return errors.New("started-rollback-quarantine requires HashiCorp destination and positive version/timeout")
	}
	if c.authorityService != "meta" && c.authorityService != "auth" {
		return errors.New("started-rollback-quarantine requires explicit Authority service meta or auth")
	}
	return nil
}

func (c *migrationRolloutCommand) validateStartedRollbackEndCLI() error {
	required := []struct {
		name  string
		value string
	}{
		{"state", c.statePath}, {"authority-source", c.authoritySource}, {"native-manifest", c.nativeManifest},
		{"native-destination", c.nativeDestination}, {"native-quarantine", c.nativeQuarantine}, {"native-drain-evidence", c.nativeDrainEvidence},
		{"hashicorp-target-manifest", c.hashicorpTargetManifest}, {"hashicorp-target-inventory", c.hashicorpTargetInventory}, {"hashicorp-target-state-dirs", c.hashicorpTargetStateDirs},
		{"hashicorp-target-quarantine", c.hashicorpTargetQuarantine}, {"hashicorp-authority-destination-dirs", c.hashicorpAuthorityDestinationDirs},
		{"hashicorp-authority-quarantine-dirs", c.hashicorpAuthorityQuarantineDirs}, {"hashicorp-conversion-receipt", c.hashicorpConversionReceipt},
		{"started-rollback-runtime", c.startedRollbackRuntime}, {"started-rollback-operation", c.startedRollbackOperation}, {"started-rollback-checkpoint", c.startedRollbackCheckpoint},
		{"started-rollback-target-proof", c.startedRollbackTargetProof},
	}
	for _, item := range required {
		if strings.TrimSpace(item.value) == "" {
			return fmt.Errorf("started-rollback-end requires %s", item.name)
		}
	}
	if c.destinationEngine != string(cm.EngineHashiCorpRaft) || c.destinationVersion == 0 || c.timeout <= 0 {
		return errors.New("started-rollback-end requires HashiCorp destination and positive version/timeout")
	}
	if c.authorityService != "meta" && c.authorityService != "auth" {
		return errors.New("started-rollback-end requires explicit Authority service meta or auth")
	}
	return nil
}

func (c *migrationRolloutCommand) prepareStartedRollback(ctx context.Context, rollout *clusterruntime.MigrationRollout) error {
	runtime, err := loadStartedRollbackRuntime(conf.ExpandUser(c.startedRollbackRuntime))
	if err != nil {
		return fmt.Errorf("started-rollback-runtime: %w", err)
	}
	target, err := cm.LoadHashiCorpTargetManifest(conf.ExpandUser(c.hashicorpTargetManifest))
	if err != nil {
		return fmt.Errorf("started-rollback target manifest: %w", err)
	}
	authorityRPC, err := loadStartedRollbackAdminRPC(runtime.Authority.AdminConfig)
	if err != nil {
		return fmt.Errorf("started-rollback Authority admin config: %w", err)
	}
	if err := validateStartedRollbackRPCCluster(authorityRPC, target.ClusterID, "Authority"); err != nil {
		return err
	}
	if err := validateStartedRollbackAuthorityServiceEndpoint(runtime.Authority.Endpoint, c.authorityService); err != nil {
		return err
	}
	options := clusterruntime.StartedRollbackAuthorityPreparationOptions{}
	if strings.TrimSpace(c.startedRollbackOwnerProof) != "" {
		options = clusterruntime.StartedRollbackAuthorityPreparationOptions{
			OwnerProofPath:        conf.ExpandUser(c.startedRollbackOwnerProof),
			OwnerEvidencePath:     conf.ExpandUser(c.startedRollbackOwnerEvidence),
			OwnerIdentity:         c.startedRollbackOwnerIdentity,
			OwnerIncarnation:      c.startedRollbackOwnerIncarnation,
			OwnerAuthorityService: c.authorityService,
			OwnerCheckpointPath:   conf.ExpandUser(c.startedRollbackCheckpoint),
		}
	}
	_, err = rollout.PrepareStartedRollbackArtifactsFromAuthorityOptions(ctx, conf.ExpandUser(c.startedRollbackOperation), clusterruntime.MigrationAuthorityOperationRPC{Endpoint: runtime.Authority.Endpoint, RPC: authorityRPC}, options)
	if err != nil {
		return fmt.Errorf("prepare started rollback artifacts: %w", err)
	}
	return nil
}

func (c *migrationRolloutCommand) prepareStartedRollbackOwnerProof(ctx context.Context, rollout *clusterruntime.MigrationRollout) error {
	operation, err := loadStartedRollbackOperation(conf.ExpandUser(c.startedRollbackOperation))
	if err != nil {
		return fmt.Errorf("started-rollback-operation: %w", err)
	}
	proofPath := conf.ExpandUser(c.startedRollbackOwnerProof)
	evidencePath := conf.ExpandUser(c.startedRollbackOwnerEvidence)
	checkpointPath := conf.ExpandUser(c.startedRollbackCheckpoint)
	if _, recovered, recoverErr := rollout.RecoverStartedRollbackOwnerProof(ctx, proofPath, evidencePath, checkpointPath); recoverErr != nil {
		return fmt.Errorf("recover retained started-rollback owner proof: %w", recoverErr)
	} else if recovered {
		return nil
	}
	runtime, err := loadStartedRollbackRuntime(conf.ExpandUser(c.startedRollbackRuntime))
	if err != nil {
		return fmt.Errorf("started-rollback-runtime: %w", err)
	}
	target, err := cm.LoadHashiCorpTargetManifest(conf.ExpandUser(c.hashicorpTargetManifest))
	if err != nil {
		return fmt.Errorf("started-rollback target manifest: %w", err)
	}
	authorityRPC, err := loadStartedRollbackAdminRPC(runtime.Authority.AdminConfig)
	if err != nil {
		return fmt.Errorf("started-rollback Authority admin config: %w", err)
	}
	if err := validateStartedRollbackRPCCluster(authorityRPC, target.ClusterID, "Authority"); err != nil {
		return err
	}
	if err := validateStartedRollbackAuthorityServiceEndpoint(runtime.Authority.Endpoint, c.authorityService); err != nil {
		return err
	}
	authority := clusterruntime.MigrationAuthorityOperationRPC{Endpoint: runtime.Authority.Endpoint, RPC: authorityRPC}
	return authority.OwnerDrainCallback(operation)(ctx, operation, func(runCtx context.Context) error {
		result, err := authority.Proof(runCtx, operation)
		if err != nil {
			return fmt.Errorf("started-rollback authenticated owner proof: %w", err)
		}
		proof, err := clusterruntime.PrepareStartedRollbackOwnerProof(runCtx, clusterruntime.StartedRollbackOwnerProofConfig{
			Rollout: rollout, EvidencePath: conf.ExpandUser(c.startedRollbackOwnerEvidence), AuthorityService: c.authorityService,
			OwnerIdentity: c.startedRollbackOwnerIdentity, OwnerIncarnation: c.startedRollbackOwnerIncarnation, Result: result,
		})
		if err != nil {
			return err
		}
		if err := clusterruntime.RetainStartedRollbackOwnerProof(runCtx, conf.ExpandUser(c.startedRollbackOwnerProof), proof); err != nil {
			return err
		}
		if err := rollout.PersistStartedRollbackOwnerProofCheckpoint(runCtx, conf.ExpandUser(c.startedRollbackCheckpoint), proof, result); err != nil {
			return fmt.Errorf("persist started-rollback owner checkpoint: %w", err)
		}
		return nil
	})
}

func (c *migrationRolloutCommand) prepareStartedRollbackTargetProof(ctx context.Context, rollout *clusterruntime.MigrationRollout) error {
	operation, err := loadStartedRollbackOperation(conf.ExpandUser(c.startedRollbackOperation))
	if err != nil {
		return fmt.Errorf("started-rollback-operation: %w", err)
	}
	runtime, err := loadStartedRollbackRuntime(conf.ExpandUser(c.startedRollbackRuntime))
	if err != nil {
		return fmt.Errorf("started-rollback-runtime: %w", err)
	}
	binding, err := c.startedRollbackTargetBinding()
	if err != nil {
		return err
	}
	targetManifest := binding.Target
	authorityRPC, err := loadStartedRollbackAdminRPC(runtime.Authority.AdminConfig)
	if err != nil {
		return fmt.Errorf("started-rollback Authority admin config: %w", err)
	}
	if err := validateStartedRollbackRPCCluster(authorityRPC, targetManifest.ClusterID, "Authority"); err != nil {
		return err
	}
	if err := validateStartedRollbackAuthorityServiceEndpoint(runtime.Authority.Endpoint, c.authorityService); err != nil {
		return err
	}
	checkpoint, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(conf.ExpandUser(c.startedRollbackCheckpoint))
	if err != nil {
		return fmt.Errorf("started-rollback-checkpoint: %w", err)
	}
	if checkpoint.Stage != "owner_drained" && checkpoint.Stage != "target_stopped" && checkpoint.Stage != "quarantine_partial" {
		return fmt.Errorf("started-rollback-target-proof requires owner_drained checkpoint, got %q", checkpoint.Stage)
	}
	ownerProof, err := clusterruntime.LoadMigrationStartedRollbackProof(conf.ExpandUser(c.startedRollbackOwnerProof))
	if err != nil {
		return fmt.Errorf("started-rollback-owner-proof: %w", err)
	}
	ownerDigest, err := clusterruntime.MigrationStartedRollbackProofSHA256(ownerProof)
	if err != nil {
		return err
	}
	if checkpoint.Stage == "owner_drained" && (checkpoint.ProofKind != "owner_drain" || checkpoint.ProofSHA256 != ownerDigest) {
		return errors.New("started-rollback owner proof does not match owner_drained checkpoint")
	}
	authority := clusterruntime.MigrationAuthorityOperationRPC{Endpoint: runtime.Authority.Endpoint, RPC: authorityRPC}
	status, err := authority.Status(ctx)
	if err != nil {
		if recoveryErr := c.recoverStartedRollbackTargetProofOffline(ctx, rollout, operation, targetManifest, runtime, checkpoint, ownerProof, ownerDigest); recoveryErr == nil {
			return nil
		} else if checkpoint.Stage == "owner_drained" || checkpoint.Stage == "target_stopped" {
			return fmt.Errorf("started-rollback Authority status: %w; offline stopped-target recovery: %v", err, recoveryErr)
		}
		return fmt.Errorf("started-rollback Authority status: %w", err)
	}
	if status.Operation == nil {
		return errors.New("started-rollback-target-proof requires an active Authority operation")
	}
	if err := cm.ValidateMigrationOperationBeginResult(status, operation); err != nil {
		return fmt.Errorf("started-rollback active Authority operation: %w", err)
	}
	if _, err := rollout.ValidateStartedRollbackProofResult(ctx, ownerProof, status); err != nil {
		return fmt.Errorf("validate retained owner proof: %w", err)
	}
	if checkpoint.Stage != "owner_drained" {
		targetProof, err := clusterruntime.LoadMigrationStartedRollbackProof(conf.ExpandUser(c.startedRollbackTargetProof))
		if err != nil {
			return fmt.Errorf("started-rollback-target-proof: %w", err)
		}
		targetDigest, err := clusterruntime.MigrationStartedRollbackProofSHA256(targetProof)
		if err != nil {
			return err
		}
		if checkpoint.ProofKind != "target_stop" || checkpoint.ProofSHA256 != targetDigest {
			return errors.New("started-rollback target proof does not match target checkpoint")
		}
		if _, err := rollout.ValidateStartedRollbackProofResult(ctx, targetProof, status); err != nil {
			return fmt.Errorf("validate retained target proof: %w", err)
		}
		return nil
	}
	completionDirectories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackCompletionDirs))
	if err != nil {
		return fmt.Errorf("started-rollback-completion-dirs: %w", err)
	}
	intentDirectories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackIntentDirs))
	if err != nil {
		return fmt.Errorf("started-rollback-intent-dirs: %w", err)
	}
	retainedTargetProofPath := conf.ExpandUser(c.startedRollbackTargetProof)
	if _, statErr := os.Lstat(retainedTargetProofPath); statErr == nil {
		completions, err := clusterruntime.LoadMigrationStartedRollbackTargetCompletionsForManifest(targetManifest, completionDirectories, intentDirectories)
		if err != nil {
			return fmt.Errorf("reload retained target completion evidence: %w", err)
		}
		return authority.OwnerDrainCallback(operation)(ctx, operation, func(runCtx context.Context) error {
			live, err := authority.Status(runCtx)
			if err != nil {
				return fmt.Errorf("started-rollback retained target Authority status: %w", err)
			}
			if live.Operation == nil {
				return errors.New("started-rollback Authority operation ended before retained target proof checkpoint")
			}
			if err := cm.ValidateMigrationOperationBeginResult(live, operation); err != nil {
				return fmt.Errorf("started-rollback retained target Authority operation: %w", err)
			}
			if err := rollout.AdvanceStartedRollbackRetainedTargetProofCheckpoint(runCtx, conf.ExpandUser(c.startedRollbackCheckpoint), retainedTargetProofPath, c.startedRollbackTargetIdentity, c.startedRollbackPreStopFrontier, completions, live); err != nil {
				return fmt.Errorf("resume retained started-rollback target proof: %w", err)
			}
			return nil
		})
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("inspect retained target proof: %w", statErr)
	}
	targetStateDirectories := binding.States
	targets := make(map[string]clusterruntime.HashiCorpStartedRollbackTargetRuntime, len(runtime.Members))
	for memberID, descriptor := range runtime.Members {
		if err := cm.ValidateHashiCorpTargetStopRequest(descriptor.Request); err != nil {
			return fmt.Errorf("target %q request: %w", memberID, err)
		}
		rpc, err := loadStartedRollbackAdminRPC(descriptor.AdminConfig)
		if err != nil {
			return fmt.Errorf("target %q admin config: %w", memberID, err)
		}
		if err := validateStartedRollbackRPCCluster(rpc, targetManifest.ClusterID, "target "+memberID); err != nil {
			return err
		}
		cancelHook, err := bindStartedRollbackHook(descriptor.CancelCommand, memberID+" cancel")
		if err != nil {
			return err
		}
		waitHook, err := bindStartedRollbackHook(descriptor.WaitCommand, memberID+" wait")
		if err != nil {
			return err
		}
		targets[memberID] = clusterruntime.HashiCorpStartedRollbackTargetRuntime{
			Endpoint: descriptor.Endpoint, RPC: rpc, Request: descriptor.Request, CompletionDirectory: descriptor.CompletionDirectory,
			CancelTarget: func(runCtx context.Context) error { return cancelHook.cancel(runCtx) }, WaitTarget: func(runCtx context.Context) (int, error) { return waitHook.wait(runCtx) },
		}
	}
	set, err := clusterruntime.NewHashiCorpStartedRollbackTargetStopInventorySet(clusterruntime.HashiCorpStartedRollbackTargetStopInventoryConfig{
		Rollout: rollout, TargetMembers: targets, TargetCompletionDirectories: completionDirectories, TargetIntentDirectories: intentDirectories,
		TargetStateDirectories: targetStateDirectories, ParallelStop: true, ParallelComplete: true,
	})
	if err != nil {
		return fmt.Errorf("build started-rollback target stop set: %w", err)
	}
	return authority.OwnerDrainCallback(operation)(ctx, operation, func(runCtx context.Context) error {
		live, err := authority.Status(runCtx)
		if err != nil {
			return fmt.Errorf("started-rollback live Authority status: %w", err)
		}
		if live.Operation == nil {
			return errors.New("started-rollback Authority operation ended before target proof")
		}
		if err := cm.ValidateMigrationOperationBeginResult(live, operation); err != nil {
			return fmt.Errorf("started-rollback target proof Authority operation: %w", err)
		}
		status, exists, err := rollout.Status()
		if err != nil || !exists || status.StartedRollbackIntent == nil {
			if err == nil {
				err = errors.New("durable started rollback intent is missing")
			}
			return err
		}
		completions, err := set.RunAllStoppedThenInventory(runCtx)
		if err != nil {
			return fmt.Errorf("started-rollback target stop/inventory: %w", err)
		}
		targetProof, err := clusterruntime.BuildMigrationStartedRollbackTargetProofFromCompletions(*status.StartedRollbackIntent, c.startedRollbackTargetIdentity, c.startedRollbackPreStopFrontier, completions)
		if err != nil {
			return err
		}
		if _, err := rollout.ValidateStartedRollbackProofResult(runCtx, targetProof, live); err != nil {
			return fmt.Errorf("validate started-rollback target proof: %w", err)
		}
		if err := clusterruntime.RetainStartedRollbackProof(runCtx, conf.ExpandUser(c.startedRollbackTargetProof), targetProof); err != nil {
			return err
		}
		if err := rollout.PersistStartedRollbackTargetProofCheckpoint(runCtx, conf.ExpandUser(c.startedRollbackCheckpoint), targetProof, live); err != nil {
			return fmt.Errorf("persist started-rollback target checkpoint: %w", err)
		}
		return nil
	})
}

// recoverStartedRollbackTargetProofOffline handles the crash window where the
// coordinator stopped every target and then died before publishing the target
// proof or the target_stopped checkpoint. The serving Authority writer is gone
// with those target processes, so proof validation reads the exact durable
// fence offline. Every member's target-owned stop intent and completion is
// reloaded from disk and the proof must reproduce the durable intent before
// the owner_drained checkpoint may advance. This path never dials a target or
// Authority and never performs Stop/Wait.
func (c *migrationRolloutCommand) recoverStartedRollbackTargetProofOffline(ctx context.Context, rollout *clusterruntime.MigrationRollout,
	operation cm.MigrationOperation, targetManifest cm.HashiCorpTargetManifest, runtime startedRollbackRuntimeDescriptor,
	checkpoint clusterruntime.MigrationStartedRollbackCheckpoint, ownerProof clusterruntime.MigrationStartedRollbackProof, ownerDigest string) error {
	if checkpoint.Stage != "owner_drained" && checkpoint.Stage != "target_stopped" {
		return fmt.Errorf("offline stopped-target recovery requires owner_drained or target_stopped checkpoint, got %q", checkpoint.Stage)
	}
	completionDirectories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackCompletionDirs))
	if err != nil {
		return fmt.Errorf("started-rollback-completion-dirs: %w", err)
	}
	intentDirectories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackIntentDirs))
	if err != nil {
		return fmt.Errorf("started-rollback-intent-dirs: %w", err)
	}
	binding, err := c.startedRollbackTargetBinding()
	if err != nil {
		return err
	}
	if binding.Target.MigrationID != targetManifest.MigrationID || binding.Target.TargetDigest != targetManifest.TargetDigest {
		return errors.New("offline stopped-target recovery effective target changed")
	}
	targetRoots := binding.Destinations
	var stoppedFence cm.MigrationFence
	for i, member := range targetManifest.Members {
		root, ok := targetRoots[member.NodeID]
		if !ok {
			return fmt.Errorf("stopped target Authority root is missing for %s", member.NodeID)
		}
		fence, err := cm.ReadMigrationFence(root, checkpoint.MigrationID)
		if err != nil {
			return fmt.Errorf("read stopped target fence for %s: %w", member.NodeID, err)
		}
		if fence.OperationToken != checkpoint.OperationToken {
			return fmt.Errorf("stopped target fence for %s does not carry the checkpoint operation token", member.NodeID)
		}
		if i == 0 {
			stoppedFence = fence
		} else if fence != stoppedFence {
			return fmt.Errorf("stopped target fence for %s differs from the other target members", member.NodeID)
		}
	}
	// Offline recovery may only consume an already stopped target. Refuse to
	// build the stop set if even one target lacks its owned stopped marker; the
	// live path is the only one allowed to issue a stop RPC.
	for _, member := range targetManifest.Members {
		intentDirectory, ok := intentDirectories[member.NodeID]
		if !ok {
			return fmt.Errorf("offline target stop intent directory is missing for %s", member.NodeID)
		}
		if _, err := os.Stat(cm.HashiCorpTargetStopStoppedMarkerPath(intentDirectory)); err != nil {
			return fmt.Errorf("offline target %s stopped marker is unavailable: %w", member.NodeID, err)
		}
	}
	targetStateDirectories := binding.States
	targets := make(map[string]clusterruntime.HashiCorpStartedRollbackTargetRuntime, len(runtime.Members))
	for memberID, descriptor := range runtime.Members {
		if err := cm.ValidateHashiCorpTargetStopRequest(descriptor.Request); err != nil {
			return fmt.Errorf("target %q request: %w", memberID, err)
		}
		rpc, err := loadStartedRollbackAdminRPC(descriptor.AdminConfig)
		if err != nil {
			return fmt.Errorf("target %q admin config: %w", memberID, err)
		}
		if err := validateStartedRollbackRPCCluster(rpc, targetManifest.ClusterID, "target "+memberID); err != nil {
			return err
		}
		cancelHook, err := bindStartedRollbackHook(descriptor.CancelCommand, memberID+" cancel")
		if err != nil {
			return err
		}
		waitHook, err := bindStartedRollbackHook(descriptor.WaitCommand, memberID+" wait")
		if err != nil {
			return err
		}
		targets[memberID] = clusterruntime.HashiCorpStartedRollbackTargetRuntime{
			Endpoint: descriptor.Endpoint, RPC: rpc, Request: descriptor.Request, CompletionDirectory: descriptor.CompletionDirectory,
			CancelTarget: func(runCtx context.Context) error { return cancelHook.cancel(runCtx) }, WaitTarget: func(runCtx context.Context) (int, error) { return waitHook.wait(runCtx) },
		}
	}
	set, err := clusterruntime.NewHashiCorpStartedRollbackTargetStopInventorySet(clusterruntime.HashiCorpStartedRollbackTargetStopInventoryConfig{
		Rollout: rollout, TargetMembers: targets, TargetCompletionDirectories: completionDirectories, TargetIntentDirectories: intentDirectories,
		TargetStateDirectories: targetStateDirectories, ParallelStop: true, ParallelComplete: true,
	})
	if err != nil {
		return fmt.Errorf("build offline started-rollback target stop set: %w", err)
	}
	completions, err := set.RunAllStoppedThenInventory(ctx)
	if err != nil {
		return fmt.Errorf("offline target completion evidence: %w", err)
	}
	status, exists, err := rollout.Status()
	if err != nil || !exists || status.StartedRollbackIntent == nil {
		if err == nil {
			err = errors.New("durable started rollback intent is missing")
		}
		return err
	}
	intent := *status.StartedRollbackIntent
	desired := cm.MigrationOperation{MigrationID: intent.MigrationID, Token: intent.OperationToken, FenceSHA256: intent.OperationFenceSHA256}
	if operation != desired {
		return errors.New("offline operation artifact differs from durable started rollback intent")
	}
	offlineOwnerDigest, err := rollout.ValidateStartedRollbackProofFromFence(ctx, ownerProof, stoppedFence)
	if err != nil {
		return fmt.Errorf("offline owner proof: %w", err)
	}
	if offlineOwnerDigest != ownerDigest {
		return errors.New("offline owner proof digest differs from retained owner checkpoint")
	}
	targetProof, err := clusterruntime.BuildMigrationStartedRollbackTargetProofFromCompletions(intent, c.startedRollbackTargetIdentity, c.startedRollbackPreStopFrontier, completions)
	if err != nil {
		return fmt.Errorf("offline target proof: %w", err)
	}
	retainedPath := conf.ExpandUser(c.startedRollbackTargetProof)
	if _, statErr := os.Lstat(retainedPath); statErr == nil {
		return rollout.AdvanceStartedRollbackRetainedTargetProofCheckpointFromFence(ctx, conf.ExpandUser(c.startedRollbackCheckpoint), retainedPath, c.startedRollbackTargetIdentity, c.startedRollbackPreStopFrontier, completions, stoppedFence)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("inspect retained offline target proof: %w", statErr)
	}
	if err := clusterruntime.RetainStartedRollbackProof(ctx, retainedPath, targetProof); err != nil {
		return err
	}
	if err := rollout.PersistStartedRollbackTargetProofCheckpointFromFence(ctx, conf.ExpandUser(c.startedRollbackCheckpoint), targetProof, stoppedFence); err != nil {
		return fmt.Errorf("persist offline started-rollback target checkpoint: %w", err)
	}
	return nil
}

func (c *migrationRolloutCommand) prepareStartedRollbackControl(ctx context.Context, rollout *clusterruntime.MigrationRollout) error {
	checkpoint, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(conf.ExpandUser(c.startedRollbackCheckpoint))
	if err != nil {
		return fmt.Errorf("started-rollback-checkpoint: %w", err)
	}
	if checkpoint.Stage != "target_stopped" {
		return fmt.Errorf("started-rollback-control requires target_stopped checkpoint, got %q", checkpoint.Stage)
	}
	targetProof, err := clusterruntime.LoadMigrationStartedRollbackProof(conf.ExpandUser(c.startedRollbackTargetProof))
	if err != nil {
		return fmt.Errorf("started-rollback-target-proof: %w", err)
	}
	targetProofDigest, err := clusterruntime.MigrationStartedRollbackProofSHA256(targetProof)
	if err != nil {
		return err
	}
	if checkpoint.ProofKind != "target_stop" || checkpoint.ProofSHA256 != targetProofDigest {
		return errors.New("started-rollback target proof does not match target_stopped checkpoint")
	}
	if targetProof.Target == nil || targetProof.Kind != "target_stop" || !targetProof.Target.Stopped || targetProof.Target.Serving || targetProof.Target.AcceptedWrites != 0 {
		return errors.New("started-rollback-control requires a complete non-serving target proof with no accepted writes")
	}
	operation, err := loadStartedRollbackOperation(conf.ExpandUser(c.startedRollbackOperation))
	if err != nil {
		return fmt.Errorf("started-rollback-operation: %w", err)
	}
	if operation.MigrationID != targetProof.MigrationID || operation.Token != targetProof.OperationToken || operation.FenceSHA256 != targetProof.OperationFenceSHA256 {
		return errors.New("started-rollback-control operation differs from the retained target proof")
	}
	status, exists, err := rollout.Status()
	if err != nil {
		return fmt.Errorf("started-rollback rollout status: %w", err)
	}
	if !exists || status.StartedRollbackIntent == nil {
		return errors.New("started-rollback-control requires a durable started rollback intent")
	}
	intent := status.StartedRollbackIntent
	if intent.MigrationID != targetProof.MigrationID || intent.AuthorityMigrationID != targetProof.AuthorityMigrationID ||
		intent.NativeMigrationID != targetProof.NativeMigrationID || intent.Destination != targetProof.Destination ||
		intent.OperationToken != targetProof.OperationToken || intent.OperationFenceSHA256 != targetProof.OperationFenceSHA256 {
		return errors.New("started-rollback-control target proof differs from the durable intent")
	}
	if intent.HoldEnded {
		return errors.New("started-rollback-control requires an unended rollback intent")
	}
	// intent.TargetStateDigest is the rollback restore baseline recorded before
	// the fence; it cannot predict the stopped Raft bytes, because a graceful
	// stop rewrites term/vote/log state. TargetStableStateDigest excludes those
	// volatile bytes and must equal every completion's stable projection. The
	// proved post-stop inventory is the observed state that the copy below must
	// reproduce byte-for-byte.
	if len(intent.TargetStateDigest) != 64 || !isLowerStartedRollbackHex(intent.TargetStateDigest) {
		return errors.New("started-rollback-control restore baseline is not a SHA-256 digest")
	}
	if len(intent.TargetStableStateDigest) != 64 || !isLowerStartedRollbackHex(intent.TargetStableStateDigest) {
		return errors.New("started-rollback-control stable target-state projection is not a SHA-256 digest")
	}
	if len(targetProof.Target.PostStopInventorySHA256) != 64 || !isLowerStartedRollbackHex(targetProof.Target.PostStopInventorySHA256) {
		return errors.New("started-rollback-control proved post-stop inventory is not a SHA-256 digest")
	}
	binding, err := c.startedRollbackTargetBinding()
	if err != nil {
		return err
	}
	targetManifest := binding.Target
	if len(targetProof.Target.Members) != len(targetManifest.Members) {
		return errors.New("started-rollback-control target proof does not cover the target manifest members")
	}
	for index, member := range targetManifest.Members {
		if targetProof.Target.Members[index].MemberID != member.NodeID {
			return fmt.Errorf("started-rollback-control target proof member %q differs from manifest member %q", targetProof.Target.Members[index].MemberID, member.NodeID)
		}
	}
	completionDirectories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackCompletionDirs))
	if err != nil {
		return fmt.Errorf("started-rollback-completion-dirs: %w", err)
	}
	intentDirectories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackIntentDirs))
	if err != nil {
		return fmt.Errorf("started-rollback-intent-dirs: %w", err)
	}
	completions, err := clusterruntime.LoadMigrationStartedRollbackTargetCompletionsForManifest(targetManifest, completionDirectories, intentDirectories)
	if err != nil {
		return fmt.Errorf("started-rollback target completions: %w", err)
	}
	if len(completions) != len(targetManifest.Members) {
		return fmt.Errorf("started-rollback-control requires %d completions, got %d", len(targetManifest.Members), len(completions))
	}
	seen := make(map[string]struct{}, len(completions))
	for _, completion := range completions {
		if completion.Completion.TargetStateInventorySHA256 != targetProof.Target.PostStopInventorySHA256 {
			return fmt.Errorf("started-rollback-control completion %q differs from the proved post-stop inventory", completion.MemberID)
		}
		if completion.Completion.TargetStateStableSHA256 != intent.TargetStableStateDigest {
			return fmt.Errorf("started-rollback-control completion %q differs from the stable target-state projection", completion.MemberID)
		}
		if _, duplicate := seen[completion.MemberID]; duplicate {
			return fmt.Errorf("started-rollback-control repeats completion %q", completion.MemberID)
		}
		seen[completion.MemberID] = struct{}{}
	}
	sources := binding.States
	sourceRoots := binding.Destinations
	controls, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackControlDirs))
	if err != nil {
		return fmt.Errorf("started-rollback-control-dirs: %w", err)
	}
	manifest, err := clusterruntime.PrepareStartedRollbackControlCopies(ctx, clusterruntime.StartedRollbackControlCopyConfig{
		Target: targetManifest, MigrationID: targetProof.MigrationID, AuthorityMigrationID: targetProof.AuthorityMigrationID,
		NativeMigrationID: targetProof.NativeMigrationID, TargetProofSHA256: targetProofDigest,
		SourceDirectories: sources, SourceRoots: sourceRoots, ControlRoots: controls,
		ExpectedInventorySHA256: targetProof.Target.PostStopInventorySHA256,
		ManifestPath:            conf.ExpandUser(c.startedRollbackControlManifest),
	})
	if err != nil {
		return fmt.Errorf("started-rollback control copies: %w", err)
	}
	if _, err := clusterruntime.MigrationStartedRollbackControlManifestSHA256(manifest); err != nil {
		return fmt.Errorf("started-rollback control manifest: %w", err)
	}
	return nil
}

func (c *migrationRolloutCommand) prepareStartedRollbackQuarantine(ctx context.Context, rollout *clusterruntime.MigrationRollout) error {
	operation, err := loadStartedRollbackOperation(conf.ExpandUser(c.startedRollbackOperation))
	if err != nil {
		return fmt.Errorf("started-rollback-operation: %w", err)
	}
	runtime, err := loadStartedRollbackRuntime(conf.ExpandUser(c.startedRollbackRuntime))
	if err != nil {
		return fmt.Errorf("started-rollback-runtime: %w", err)
	}
	binding, err := c.startedRollbackTargetBinding()
	if err != nil {
		return err
	}
	targetManifest := binding.Target
	checkpoint, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(conf.ExpandUser(c.startedRollbackCheckpoint))
	if err != nil {
		return fmt.Errorf("started-rollback-checkpoint: %w", err)
	}
	if checkpoint.Stage != "target_stopped" && checkpoint.Stage != "quarantine_partial" {
		return fmt.Errorf("started-rollback-quarantine requires target_stopped or quarantine_partial checkpoint, got %q", checkpoint.Stage)
	}
	targetProof, err := clusterruntime.LoadMigrationStartedRollbackProof(conf.ExpandUser(c.startedRollbackTargetProof))
	if err != nil {
		return fmt.Errorf("started-rollback-target-proof: %w", err)
	}
	targetDigest, err := clusterruntime.MigrationStartedRollbackProofSHA256(targetProof)
	if err != nil {
		return err
	}
	if checkpoint.ProofKind != "target_stop" || checkpoint.ProofSHA256 != targetDigest {
		return errors.New("started-rollback target proof does not match quarantine checkpoint")
	}
	var authority clusterruntime.MigrationAuthorityOperationRPC
	var status cm.MigrationAdminResult
	if strings.TrimSpace(c.startedRollbackControlManifest) != "" {
		authority, status, err = c.resolveControlBoundAuthority(ctx, runtime, targetProof, operation, targetManifest)
		if err != nil {
			return err
		}
	} else {
		authorityRPC, err := loadStartedRollbackAdminRPC(runtime.Authority.AdminConfig)
		if err != nil {
			return fmt.Errorf("started-rollback Authority admin config: %w", err)
		}
		if err := validateStartedRollbackRPCCluster(authorityRPC, targetManifest.ClusterID, "Authority"); err != nil {
			return err
		}
		if err := validateStartedRollbackAuthorityServiceEndpoint(runtime.Authority.Endpoint, c.authorityService); err != nil {
			return err
		}
		authority = clusterruntime.MigrationAuthorityOperationRPC{Endpoint: runtime.Authority.Endpoint, RPC: authorityRPC}
		status, err = authority.Status(ctx)
		if err != nil {
			return fmt.Errorf("started-rollback Authority status: %w", err)
		}
	}
	if status.Operation == nil {
		return errors.New("started-rollback-quarantine requires an active Authority operation")
	}
	if err := cm.ValidateMigrationOperationBeginResult(status, operation); err != nil {
		return fmt.Errorf("started-rollback active Authority operation: %w", err)
	}
	if _, err := rollout.ValidateStartedRollbackProofResult(ctx, targetProof, status); err != nil {
		return fmt.Errorf("validate retained target proof: %w", err)
	}
	quarantine, err := clusterruntime.NewHashiCorpStartedRollbackQuarantineSet(rollout)
	if err != nil {
		return fmt.Errorf("build started-rollback quarantine set: %w", err)
	}
	return authority.OwnerDrainCallback(operation)(ctx, operation, func(runCtx context.Context) error {
		live, err := authority.Status(runCtx)
		if err != nil {
			return fmt.Errorf("started-rollback live Authority status: %w", err)
		}
		if live.Operation == nil {
			return errors.New("started-rollback Authority operation ended before quarantine")
		}
		if err := cm.ValidateMigrationOperationBeginResult(live, operation); err != nil {
			return fmt.Errorf("started-rollback quarantine Authority operation: %w", err)
		}
		status, exists, err := rollout.Status()
		if err != nil || !exists || status.StartedRollbackIntent == nil {
			if err == nil {
				err = errors.New("durable started rollback intent is missing")
			}
			return err
		}
		completed := append([]string(nil), checkpoint.CompletedMemberIDs...)
		known := make(map[string]struct{}, len(completed))
		for _, id := range completed {
			known[id] = struct{}{}
		}
		pending := make([]clusterruntime.MigrationStartedRollbackMemberProof, 0, len(targetProof.Target.Members))
		for _, member := range targetProof.Target.Members {
			if _, ok := known[member.MemberID]; !ok {
				pending = append(pending, member)
			}
		}
		if len(pending) != 0 {
			if err := quarantine.Members(clusterruntime.StartedRollbackTargetInventoryContext(runCtx, targetProof.Target.PostStopInventorySHA256), pending); err != nil {
				return fmt.Errorf("started-rollback quarantine: %w", err)
			}
			for _, member := range pending {
				completed = append(completed, member.MemberID)
			}
		}
		if err := rollout.PersistStartedRollbackQuarantineCheckpoint(runCtx, conf.ExpandUser(c.startedRollbackCheckpoint), targetProof, live, completed); err != nil {
			return fmt.Errorf("persist started-rollback quarantine checkpoint: %w", err)
		}
		return nil
	})
}

func (c *migrationRolloutCommand) prepareStartedRollbackEnd(ctx context.Context, rollout *clusterruntime.MigrationRollout) error {
	checkpointPath := conf.ExpandUser(c.startedRollbackCheckpoint)
	checkpoint, err := clusterruntime.LoadMigrationStartedRollbackCheckpoint(checkpointPath)
	if err != nil {
		return fmt.Errorf("started-rollback-checkpoint: %w", err)
	}
	targetProof, err := clusterruntime.LoadMigrationStartedRollbackProof(conf.ExpandUser(c.startedRollbackTargetProof))
	if err != nil {
		return fmt.Errorf("started-rollback-target-proof: %w", err)
	}
	if err := validateStartedRollbackEndCheckpoint(checkpoint, targetProof); err != nil {
		return err
	}
	if checkpoint.Stage == "closed" {
		// A validated terminal checkpoint needs no credential, target manifest or
		// live Authority observation. Passing through the durable helper still
		// checks that the checkpoint belongs to this rollout state before success
		// can be reported after service retirement.
		if err := rollout.PersistStartedRollbackEndCheckpoint(ctx, checkpointPath, cm.MigrationOperation{}, cm.MigrationAdminResult{}); err != nil {
			return fmt.Errorf("validate terminal started-rollback checkpoint: %w", err)
		}
		return nil
	}
	operation, err := loadStartedRollbackOperation(conf.ExpandUser(c.startedRollbackOperation))
	if err != nil {
		return fmt.Errorf("started-rollback-operation: %w", err)
	}
	runtime, err := loadStartedRollbackRuntime(conf.ExpandUser(c.startedRollbackRuntime))
	if err != nil {
		return fmt.Errorf("started-rollback-runtime: %w", err)
	}
	binding, err := c.startedRollbackTargetBinding()
	if err != nil {
		return err
	}
	targetManifest := binding.Target
	var authority clusterruntime.MigrationAuthorityOperationRPC
	var status cm.MigrationAdminResult
	if strings.TrimSpace(c.startedRollbackControlManifest) != "" {
		authority, status, err = c.resolveControlBoundAuthority(ctx, runtime, targetProof, operation, targetManifest)
		if err != nil {
			return err
		}
	} else {
		authorityRPC, err := loadStartedRollbackAdminRPC(runtime.Authority.AdminConfig)
		if err != nil {
			return fmt.Errorf("started-rollback Authority admin config: %w", err)
		}
		if err := validateStartedRollbackRPCCluster(authorityRPC, targetManifest.ClusterID, "Authority"); err != nil {
			return err
		}
		if err := validateStartedRollbackAuthorityServiceEndpoint(runtime.Authority.Endpoint, c.authorityService); err != nil {
			return err
		}
		authority = clusterruntime.MigrationAuthorityOperationRPC{Endpoint: runtime.Authority.Endpoint, RPC: authorityRPC}
		status, err = authority.Status(ctx)
		if err != nil {
			return fmt.Errorf("started-rollback Authority status: %w", err)
		}
	}
	return c.endStartedRollbackHold(ctx, rollout, checkpointPath, checkpoint, operation, authority, status)
}

// endStartedRollbackHold performs the exact-token End against the selected
// Authority endpoint and advances the checkpoint to hold_ended/closed. The
// caller has already bound the endpoint to the retained proof and operation.
func (c *migrationRolloutCommand) endStartedRollbackHold(ctx context.Context, rollout *clusterruntime.MigrationRollout, checkpointPath string, checkpoint clusterruntime.MigrationStartedRollbackCheckpoint, operation cm.MigrationOperation, authority clusterruntime.MigrationAuthorityOperationRPC, status cm.MigrationAdminResult) error {
	action, err := classifyStartedRollbackEndStatus(checkpoint.Stage, operation, status)
	if err != nil {
		return err
	}
	if action == startedRollbackEndRecovered {
		if err := rollout.PersistStartedRollbackEndCheckpoint(ctx, checkpointPath, operation, status); err != nil {
			return fmt.Errorf("recover started-rollback closed checkpoint: %w", err)
		}
		return nil
	}
	return authority.OwnerDrainCallback(operation)(ctx, operation, func(runCtx context.Context) error {
		endResult, endErr := authority.End(runCtx, operation)
		if endErr != nil {
			recovered, statusErr := authority.Status(runCtx)
			if statusErr != nil {
				return fmt.Errorf("started-rollback End response and status recovery failed: %v; original End: %w", statusErr, endErr)
			}
			if recovered.Operation != nil || recovered.Fence == nil || recovered.Fence.OperationToken != "" {
				return endErr
			}
			endResult = recovered
		}
		if err := rollout.PersistStartedRollbackEndCheckpoint(runCtx, checkpointPath, operation, endResult); err != nil {
			return fmt.Errorf("persist started-rollback end checkpoint: %w", err)
		}
		return nil
	})
}

func (c *migrationRolloutCommand) newStartedRollbackExecutor(rollout *clusterruntime.MigrationRollout) (*clusterruntime.StartedRollbackExecutor, error) {
	operation, err := loadStartedRollbackOperation(conf.ExpandUser(c.startedRollbackOperation))
	if err != nil {
		return nil, fmt.Errorf("started-rollback-operation: %w", err)
	}
	runtime, err := loadStartedRollbackRuntime(conf.ExpandUser(c.startedRollbackRuntime))
	if err != nil {
		return nil, fmt.Errorf("started-rollback-runtime: %w", err)
	}
	completionDirectories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackCompletionDirs))
	if err != nil {
		return nil, fmt.Errorf("started-rollback-completion-dirs: %w", err)
	}
	intentDirectories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.startedRollbackIntentDirs))
	if err != nil {
		return nil, fmt.Errorf("started-rollback-intent-dirs: %w", err)
	}
	binding, err := c.startedRollbackTargetBinding()
	if err != nil {
		return nil, err
	}
	targetStateDirectories := binding.States
	quarantine, err := clusterruntime.NewHashiCorpStartedRollbackQuarantineSet(rollout)
	if err != nil {
		return nil, err
	}
	targetManifest := binding.Target
	authorityRPC, err := loadStartedRollbackAdminRPC(runtime.Authority.AdminConfig)
	if err != nil {
		return nil, fmt.Errorf("started-rollback Authority admin config: %w", err)
	}
	if err := validateStartedRollbackRPCCluster(authorityRPC, targetManifest.ClusterID, "Authority"); err != nil {
		return nil, err
	}
	if err := validateStartedRollbackAuthorityServiceEndpoint(runtime.Authority.Endpoint, c.authorityService); err != nil {
		return nil, err
	}
	targets := make(map[string]clusterruntime.HashiCorpStartedRollbackTargetRuntime, len(runtime.Members))
	for memberID, descriptor := range runtime.Members {
		if err := cm.ValidateHashiCorpTargetStopRequest(descriptor.Request); err != nil {
			return nil, fmt.Errorf("target %q request: %w", memberID, err)
		}
		rpc, err := loadStartedRollbackAdminRPC(descriptor.AdminConfig)
		if err != nil {
			return nil, fmt.Errorf("target %q admin config: %w", memberID, err)
		}
		if err := validateStartedRollbackRPCCluster(rpc, targetManifest.ClusterID, "target "+memberID); err != nil {
			return nil, err
		}
		cancelHook, err := bindStartedRollbackHook(descriptor.CancelCommand, memberID+" cancel")
		if err != nil {
			return nil, err
		}
		waitHook, err := bindStartedRollbackHook(descriptor.WaitCommand, memberID+" wait")
		if err != nil {
			return nil, err
		}
		targets[memberID] = clusterruntime.HashiCorpStartedRollbackTargetRuntime{
			Endpoint: descriptor.Endpoint, RPC: rpc, Request: descriptor.Request,
			CompletionDirectory: descriptor.CompletionDirectory,
			CancelTarget:        func(ctx context.Context) error { return cancelHook.cancel(ctx) },
			WaitTarget:          func(ctx context.Context) (int, error) { return waitHook.wait(ctx) },
		}
	}
	ownerProofPath := conf.ExpandUser(c.startedRollbackOwnerProof)
	ownerEvidencePath := conf.ExpandUser(c.startedRollbackOwnerEvidence)
	ownerIdentity, ownerIncarnation := c.startedRollbackOwnerIdentity, c.startedRollbackOwnerIncarnation
	ownerProof := func(ctx context.Context) (clusterruntime.MigrationStartedRollbackProof, error) {
		proofResult, err := (clusterruntime.MigrationAuthorityOperationRPC{Endpoint: runtime.Authority.Endpoint, RPC: authorityRPC}).Proof(ctx, operation)
		if err != nil {
			return clusterruntime.MigrationStartedRollbackProof{}, fmt.Errorf("started-rollback authenticated owner proof: %w", err)
		}
		proof, err := clusterruntime.PrepareStartedRollbackOwnerProof(ctx, clusterruntime.StartedRollbackOwnerProofConfig{
			Rollout: rollout, EvidencePath: ownerEvidencePath, AuthorityService: c.authorityService,
			OwnerIdentity: ownerIdentity, OwnerIncarnation: ownerIncarnation, Result: proofResult,
		})
		if err != nil {
			return clusterruntime.MigrationStartedRollbackProof{}, err
		}
		if err := clusterruntime.RetainStartedRollbackOwnerProof(ctx, ownerProofPath, proof); err != nil {
			return clusterruntime.MigrationStartedRollbackProof{}, err
		}
		return proof, nil
	}
	return clusterruntime.NewHashiCorpStartedRollbackRuntimeExecutor(clusterruntime.HashiCorpStartedRollbackRuntimeConfig{
		Rollout: rollout, CheckpointPath: conf.ExpandUser(c.startedRollbackCheckpoint),
		Authority:  clusterruntime.HashiCorpStartedRollbackAuthorityRuntime{Endpoint: runtime.Authority.Endpoint, RPC: authorityRPC, Operation: operation},
		OwnerProof: ownerProof, QuarantineMembers: quarantine.MembersCallback(), TargetMembers: targets,
		TargetCompletionDirectories: completionDirectories, TargetIntentDirectories: intentDirectories,
		TargetStateDirectories: targetStateDirectories, TargetIdentity: c.startedRollbackTargetIdentity,
		PreStopFrontierSHA256: c.startedRollbackPreStopFrontier,
		// Each HashiCorp target member has an independent stop endpoint and
		// completion directory. The typed set preserves the all-stopped
		// inventory barrier while overlapping the network/process waits.
		ParallelStop: true, ParallelComplete: true,
	})
}

func validateStartedRollbackAuthorityServiceEndpoint(endpoint, service string) error {
	u, err := url.Parse(endpoint)
	if err != nil {
		return fmt.Errorf("started-rollback Authority endpoint: %w", err)
	}
	expected := "/v1/control"
	if service == "auth" {
		expected = "/v1/auth/control"
	}
	if (service != "meta" && service != "auth") || u.Path != expected {
		return fmt.Errorf("started-rollback Authority endpoint path %q does not match explicit service %q", u.Path, service)
	}
	return nil
}

func loadStartedRollbackRuntime(path string) (startedRollbackRuntimeDescriptor, error) {
	var descriptor startedRollbackRuntimeDescriptor
	if err := rejectServerPathSymlinks(path); err != nil {
		return descriptor, err
	}
	raw, err := readServerBoundedRegularFile(path, 256<<10, "started rollback runtime must be a bounded regular file")
	if err != nil {
		return descriptor, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&descriptor); err != nil {
		return descriptor, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return descriptor, errors.New("started rollback runtime has trailing data")
	}
	canonical, err := json.Marshal(descriptor)
	if err != nil || !bytes.Equal(raw, canonical) {
		return descriptor, errors.New("started rollback runtime is not canonical JSON")
	}
	if len(descriptor.Members) == 0 {
		return descriptor, errors.New("started rollback runtime requires target member descriptors")
	}
	if len(descriptor.ControlMembers) == 0 {
		if strings.TrimSpace(descriptor.Authority.Endpoint) == "" || strings.TrimSpace(descriptor.Authority.AdminConfig) == "" {
			return descriptor, errors.New("started rollback runtime requires Authority and target member descriptors")
		}
		if err := clusterruntime.ValidateHashiCorpStartedRollbackEndpoint(descriptor.Authority.Endpoint, "Authority"); err != nil {
			return descriptor, err
		}
	} else if descriptor.Authority.Endpoint != "" || descriptor.Authority.AdminConfig != "" {
		if strings.TrimSpace(descriptor.Authority.Endpoint) == "" || strings.TrimSpace(descriptor.Authority.AdminConfig) == "" {
			return descriptor, errors.New("started rollback runtime Authority descriptor must set both endpoint and admin config")
		}
		if err := clusterruntime.ValidateHashiCorpStartedRollbackEndpoint(descriptor.Authority.Endpoint, "Authority"); err != nil {
			return descriptor, err
		}
	}
	for memberID, member := range descriptor.Members {
		if err := clusterruntime.ValidateHashiCorpStartedRollbackEndpoint(member.Endpoint, "target "+memberID); err != nil {
			return descriptor, err
		}
	}
	endpoints := make(map[string]string, len(descriptor.ControlMembers))
	directories := make(map[string]string, len(descriptor.ControlMembers))
	for memberID, member := range descriptor.ControlMembers {
		if strings.TrimSpace(member.AdminConfig) == "" {
			return descriptor, fmt.Errorf("started rollback runtime control member %q requires an admin config", memberID)
		}
		if err := clusterruntime.ValidateHashiCorpStartedRollbackEndpoint(member.Endpoint, "control "+memberID); err != nil {
			return descriptor, err
		}
		if !filepath.IsAbs(member.Directory) || filepath.Clean(member.Directory) != member.Directory {
			return descriptor, fmt.Errorf("started rollback runtime control member %q requires a clean absolute directory", memberID)
		}
		if previous, duplicate := endpoints[member.Endpoint]; duplicate {
			return descriptor, fmt.Errorf("started rollback runtime control members %q and %q share endpoint %s", previous, memberID, member.Endpoint)
		}
		endpoints[member.Endpoint] = memberID
		if previous, duplicate := directories[member.Directory]; duplicate {
			return descriptor, fmt.Errorf("started rollback runtime control members %q and %q share directory %s", previous, memberID, member.Directory)
		}
		directories[member.Directory] = memberID
	}
	return descriptor, nil
}

func loadStartedRollbackOperation(path string) (cm.MigrationOperation, error) {
	var operation cm.MigrationOperation
	if err := rejectServerPathSymlinks(path); err != nil {
		return operation, err
	}
	raw, err := readServerBoundedRegularFile(path, 16<<10, "started rollback operation must be a bounded regular file")
	if err != nil {
		return operation, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&operation); err != nil {
		return operation, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return operation, errors.New("started rollback operation has trailing data")
	}
	canonical, err := json.Marshal(operation)
	if err != nil || !bytes.Equal(raw, canonical) {
		return operation, errors.New("started rollback operation is not canonical JSON")
	}
	if len(operation.MigrationID) != 32 || !isLowerStartedRollbackHex(operation.MigrationID) ||
		len(operation.Token) != 64 || !isLowerStartedRollbackHex(operation.Token) ||
		len(operation.FenceSHA256) != 64 || !isLowerStartedRollbackHex(operation.FenceSHA256) {
		return operation, errors.New("started rollback operation has invalid identity, token or fence digest")
	}
	return operation, nil
}

func isLowerStartedRollbackHex(value string) bool {
	_, err := hex.DecodeString(value)
	return err == nil && value == strings.ToLower(value)
}

func loadStartedRollbackAdminRPC(path string) (cluster.RPCClientConfig, error) {
	path = conf.ExpandUser(path)
	if err := rejectServerPathSymlinks(path); err != nil {
		return cluster.RPCClientConfig{}, err
	}
	config, err := cluster.LoadConfig(path)
	if err != nil {
		return cluster.RPCClientConfig{}, err
	}
	if config.Role != "admin" {
		return cluster.RPCClientConfig{}, errors.New("started rollback runtime requires an admin cluster config")
	}
	return config.RPCConfig(), nil
}

func validateStartedRollbackRPCCluster(rpc cluster.RPCClientConfig, targetClusterID, role string) error {
	if strings.TrimSpace(targetClusterID) == "" || rpc.ClusterID != targetClusterID {
		return fmt.Errorf("started-rollback %s admin config cluster %q differs from target cluster %q", role, rpc.ClusterID, targetClusterID)
	}
	return nil
}

func validateStartedRollbackHook(argv []string, role string) ([]string, error) {
	if len(argv) == 0 {
		return nil, fmt.Errorf("started rollback target %s hook is required", role)
	}
	raw, err := json.Marshal(argv)
	if err != nil {
		return nil, err
	}
	parsed, err := clusterruntime.ParseProcessCommand(string(raw))
	if err != nil {
		return nil, fmt.Errorf("started rollback target %s hook: %w", role, err)
	}
	return parsed, nil
}

// startedRollbackHook binds a lifecycle helper to the exact executable that
// was inspected while loading the runtime descriptor. The descriptor may be
// durable for longer than one process invocation, so checking the executable
// only once is insufficient: an operator could replace a helper after load
// and before a retry. The digest is rechecked immediately before each exec.
// This is a same-host replacement guard; it is not an exec-FD pin or a
// cross-host fencing mechanism.
type startedRollbackHook struct {
	argv       []string
	executable string
	digest     [sha256.Size]byte
	role       string
}

func bindStartedRollbackHook(argv []string, role string) (startedRollbackHook, error) {
	var hook startedRollbackHook
	validated, err := validateStartedRollbackHook(argv, role)
	if err != nil {
		return hook, err
	}
	resolved, err := exec.LookPath(validated[0])
	if err != nil {
		return hook, fmt.Errorf("started rollback target %s executable: %w", role, err)
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		return hook, fmt.Errorf("started rollback target %s executable path: %w", role, err)
	}
	resolved, err = filepath.EvalSymlinks(resolved)
	if err != nil {
		return hook, fmt.Errorf("started rollback target %s executable identity: %w", role, err)
	}
	canonical := append([]string(nil), validated...)
	canonical[0] = resolved
	if _, err := validateStartedRollbackHook(canonical, role); err != nil {
		return hook, err
	}
	digest, err := hashStartedRollbackExecutable(resolved)
	if err != nil {
		return hook, fmt.Errorf("started rollback target %s executable identity: %w", role, err)
	}
	copy(hook.digest[:], digest[:])
	hook.argv, hook.executable, hook.role = canonical, resolved, role
	return hook, nil
}

func hashStartedRollbackExecutable(path string) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	file, err := os.Open(path)
	if err != nil {
		return digest, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return digest, err
	}
	if !info.Mode().IsRegular() {
		return digest, fmt.Errorf("executable is not a regular file")
	}
	hasher := sha256.New()
	if _, err := io.Copy(hasher, file); err != nil {
		return digest, err
	}
	copy(digest[:], hasher.Sum(nil))
	return digest, nil
}

func (h startedRollbackHook) verify() error {
	actual, err := hashStartedRollbackExecutable(h.executable)
	if err != nil {
		return fmt.Errorf("started rollback target %s executable identity: %w", h.role, err)
	}
	if actual != h.digest {
		return fmt.Errorf("started rollback target %s executable changed after descriptor load", h.role)
	}
	return nil
}

func (h startedRollbackHook) cancel(ctx context.Context) error {
	if ctx == nil {
		return errors.New("started rollback cancel context is nil")
	}
	if err := h.verify(); err != nil {
		return err
	}
	command := exec.CommandContext(ctx, h.argv[0], h.argv[1:]...)
	return command.Run()
}

func (h startedRollbackHook) wait(ctx context.Context) (int, error) {
	if ctx == nil {
		return 0, errors.New("started rollback wait context is nil")
	}
	if err := h.verify(); err != nil {
		return 0, err
	}
	command := exec.CommandContext(ctx, h.argv[0], h.argv[1:]...)
	err := command.Run()
	if err == nil {
		return 0, nil
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), nil
	}
	return 0, err
}

func runStartedRollbackCancel(ctx context.Context, argv []string) error {
	if ctx == nil {
		return errors.New("started rollback cancel context is nil")
	}
	hook, err := bindStartedRollbackHook(argv, "cancel")
	if err != nil {
		return err
	}
	return hook.cancel(ctx)
}

func runStartedRollbackWait(ctx context.Context, argv []string) (int, error) {
	if ctx == nil {
		return 0, errors.New("started rollback wait context is nil")
	}
	hook, err := bindStartedRollbackHook(argv, "wait")
	if err != nil {
		return 0, err
	}
	return hook.wait(ctx)
}
