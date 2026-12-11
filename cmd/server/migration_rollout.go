package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// migrationRolloutCommand is the operator CLI for the shared durable
// coordinator. It has no service process ownership: every lifecycle action is
// an explicit direct argv supplied by the operator.
type migrationRolloutCommand struct {
	authorityService                   string
	hashicorpFirstStartServingHold     bool
	hashicorpFirstStartServingHistory  bool
	hashicorpInitializationTransition  bool
	hashicorpInitializationSourceImage string
	hashicorpActivationIntent          string
	hashicorpInitializationProof       string
	hashicorpServingReleasePlan        string
	hashicorpInitializationEndpoints   string
	hashicorpInitializationAdminConfig string
	action                             string

	statePath, authoritySource, authorityDestination                                                                        string
	nativeManifest, nativeDestination                                                                                       string
	authorityQuarantine, nativeQuarantine                                                                                   string
	metaQuiesceEvidence, authQuiesceEvidence, nativeDrainEvidence                                                           string
	hashicorpTargetManifest, hashicorpTargetInventory, hashicorpTargetStateDirs                                             string
	hashicorpStartedRollbackPlan, hashicorpMembershipPlan                                                                   string
	hashicorpAuthorityDestinationDirs                                                                                       string
	hashicorpAuthorityQuarantineDirs                                                                                        string
	hashicorpTargetRuntimeConfigs                                                                                           string
	hashicorpTargetRuntimeConfigsRequired                                                                                   bool
	hashicorpTargetProductionPreflight                                                                                      bool
	sourceAuthorityConfig                                                                                                   string
	hashicorpConversionReceipt                                                                                              string
	hashicorpFirstStartRestoreBundle, hashicorpFirstStartSeedInventory                                                      string
	hashicorpTargetSourceInventory, hashicorpTargetSourceStateDirs, hashicorpSourceMembership, hashicorpTargetQuarantine    string
	hashicorpSourceCapture                                                                                                  string
	startedRollbackCheckpoint, startedRollbackOwnerProof, startedRollbackRuntime, startedRollbackOperation                  string
	startedRollbackOwnerEvidence, startedRollbackOwnerIdentity, startedRollbackOwnerIncarnation, startedRollbackTargetProof string
	startedRollbackCompletionDirs, startedRollbackIntentDirs, startedRollbackTargetIdentity, startedRollbackPreStopFrontier string
	startedRollbackControlDirs, startedRollbackControlManifest                                                              string
	destinationEngine                                                                                                       string
	destinationVersion                                                                                                      uint64
	stopCommand, fenceCommand, startCommand                                                                                 string
	confirmCommand, rollbackCommand                                                                                         string
	timeout                                                                                                                 time.Duration
}

func (c *migrationRolloutCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "preflight" && args[0] != "step" && args[0] != "rollback" && args[0] != "started-rollback" && args[0] != "started-rollback-prepare" && args[0] != "started-rollback-owner-proof" && args[0] != "started-rollback-target-proof" && args[0] != "started-rollback-control" && args[0] != "started-rollback-quarantine" && args[0] != "started-rollback-end") {
		return errors.New("server migration-rollout requires preflight, step, rollback, started-rollback, started-rollback-prepare, started-rollback-owner-proof, started-rollback-target-proof, started-rollback-control, started-rollback-quarantine or started-rollback-end")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-rollout "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_rollout"
	f.StringConfigVar(&c.authorityService, "authority-service", group, "authority_service", "", "Authority service meta or auth; empty preserves legacy two-service evidence")
	f.StringConfigVar(&c.statePath, "state", group, "state", "", "durable rollout state JSON")
	f.StringConfigVar(&c.authoritySource, "authority-source", group, "authority_source", "", "stopped source Authority directory")
	f.StringConfigVar(&c.authorityDestination, "authority-destination", group, "authority_destination", "", "prepared Authority destination directory")
	f.StringConfigVar(&c.nativeManifest, "native-manifest", group, "native_manifest", "", "native migration manifest JSON")
	f.StringConfigVar(&c.nativeDestination, "native-destination", group, "native_destination", "", "prepared native destination directory")
	f.StringConfigVar(&c.authorityQuarantine, "authority-quarantine", group, "authority_quarantine", "", "Authority rollback quarantine directory")
	f.StringConfigVar(&c.nativeQuarantine, "native-quarantine", group, "native_quarantine", "", "native rollback quarantine directory")
	f.StringConfigVar(&c.metaQuiesceEvidence, "meta-quiesce-evidence", group, "meta_quiesce_evidence", "", "Meta quiesce evidence file written by confirm/rollback commands")
	f.StringConfigVar(&c.authQuiesceEvidence, "auth-quiesce-evidence", group, "auth_quiesce_evidence", "", "Auth quiesce evidence file written by confirm/rollback commands")
	f.StringConfigVar(&c.nativeDrainEvidence, "native-drain-evidence", group, "native_drain_evidence", "", "native drain evidence file written by confirm/rollback commands")
	f.StringConfigVar(&c.hashicorpTargetManifest, "hashicorp-target-manifest", group, "hashicorp_target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.hashicorpTargetInventory, "hashicorp-target-inventory", group, "hashicorp_target_inventory", "", "canonical per-member HashiCorp state inventory JSON")
	f.StringConfigVar(&c.hashicorpConversionReceipt, "hashicorp-conversion-receipt", group, "hashicorp_conversion_receipt", "", "bound HashiCorp conversion receipt JSON")
	f.StringConfigVar(&c.hashicorpTargetStateDirs, "hashicorp-target-state-dirs", group, "hashicorp_target_state_dirs", "", "JSON map of HashiCorp member IDs to state directories")
	f.StringConfigVar(&c.hashicorpStartedRollbackPlan, "hashicorp-started-rollback-plan", group, "hashicorp_started_rollback_plan", "", "canonical derived started-rollback plan binding the effective target and widened member directories")
	f.StringConfigVar(&c.hashicorpMembershipPlan, "hashicorp-membership-plan", group, "hashicorp_membership_plan", "", "live HashiCorp membership plan file revalidated by every started-rollback action")
	f.StringConfigVar(&c.hashicorpAuthorityDestinationDirs, "hashicorp-authority-destination-dirs", group, "hashicorp_authority_destination_dirs", "", "JSON map of HashiCorp member IDs to prepared Authority runtime directories")
	f.StringConfigVar(&c.hashicorpAuthorityQuarantineDirs, "hashicorp-authority-quarantine-dirs", group, "hashicorp_authority_quarantine_dirs", "", "JSON map of HashiCorp member IDs to Authority runtime quarantine directories")
	f.StringConfigVar(&c.hashicorpTargetRuntimeConfigs, "hashicorp-target-runtime-configs", group, "hashicorp_target_runtime_configs", "", "canonical JSON map of effective HashiCorp member IDs to product cluster config files")
	f.BoolConfigVar(&c.hashicorpTargetRuntimeConfigsRequired, "hashicorp-target-runtime-configs-required", group, "hashicorp_target_runtime_configs_required", false, "require an exact product runtime-config gate before Stop, Fence or Start")
	f.BoolConfigVar(&c.hashicorpTargetProductionPreflight, "hashicorp-target-production-preflight", group, "hashicorp_target_production_preflight", false, "require every target runtime config to pass the non-loopback production address gate before Stop, Fence or Start")
	f.StringConfigVar(&c.sourceAuthorityConfig, "source-authority-config", group, "source_authority_config", "", "admin cluster identity used for a read-only source quorum preflight before the first Stop")
	f.StringConfigVar(&c.hashicorpTargetSourceInventory, "hashicorp-target-source-inventory", group, "hashicorp_target_source_inventory", "", "canonical source HashiCorp state inventory JSON for transfer")
	f.StringConfigVar(&c.hashicorpFirstStartRestoreBundle, "hashicorp-first-start-restore-bundle", group, "hashicorp_first_start_restore_bundle", "", "offline HashiCorp first-start restore bundle JSON")
	f.StringConfigVar(&c.hashicorpFirstStartSeedInventory, "hashicorp-first-start-seed-inventory", group, "hashicorp_first_start_seed_inventory", "", "offline HashiCorp first-start seed inventory JSON")
	f.BoolConfigVar(&c.hashicorpFirstStartServingHold, "hashicorp-first-start-serving-hold", group, "hashicorp_first_start_serving_hold", false, "stage first-start services behind required holds; complete transition authorization remains required")
	f.BoolConfigVar(&c.hashicorpFirstStartServingHistory, "hashicorp-first-start-serving-history", group, "hashicorp_first_start_serving_history", false, "require durable pre-start serving history and grant intent; requires serving hold")
	f.BoolConfigVar(&c.hashicorpInitializationTransition, "hashicorp-initialization-transition", group, "hashicorp_initialization_transition", false, "verify and durably resume the whole-target first-start initialization transition; requires serving hold and history")
	f.StringConfigVar(&c.hashicorpInitializationSourceImage, "hashicorp-initialization-source-image", group, "hashicorp_initialization_source_image", "", "directory retaining the original CPFSAIM1 source image and artifact")
	f.StringConfigVar(&c.hashicorpActivationIntent, "hashicorp-activation-intent", group, "hashicorp_activation_intent", "", "immutable first-start activation intent JSON")
	f.StringConfigVar(&c.hashicorpInitializationProof, "hashicorp-initialization-proof", group, "hashicorp_initialization_proof", "", "immutable authenticated whole-target initialization proof JSON")
	f.StringConfigVar(&c.hashicorpServingReleasePlan, "hashicorp-serving-release-plan", group, "hashicorp_serving_release_plan", "", "immutable first-start serving release plan JSON")
	f.StringConfigVar(&c.hashicorpInitializationEndpoints, "hashicorp-initialization-endpoints", group, "hashicorp_initialization_endpoints", "", "canonical JSON map of exact target member IDs to HTTP(S) control origins")
	f.StringConfigVar(&c.hashicorpInitializationAdminConfig, "hashicorp-initialization-admin-config", group, "hashicorp_initialization_admin_config", "", "admin cluster identity config used only for authenticated initialization RPC")
	f.StringConfigVar(&c.hashicorpTargetSourceStateDirs, "hashicorp-target-source-state-dirs", group, "hashicorp_target_source_state_dirs", "", "JSON map of source HashiCorp member IDs to state directories")
	f.StringConfigVar(&c.hashicorpSourceMembership, "hashicorp-source-membership", group, "hashicorp_source_membership", "", "weighted source membership evidence JSON required for weighted-to-HashiCorp rollout")
	f.StringConfigVar(&c.hashicorpSourceCapture, "hashicorp-source-capture", group, "hashicorp_source_capture", "", "authenticated weighted source capture JSON bound to the rollout cut")
	f.StringConfigVar(&c.hashicorpTargetQuarantine, "hashicorp-target-quarantine", group, "hashicorp_target_quarantine", "", "HashiCorp target-state rollback quarantine directory")
	f.StringConfigVar(&c.startedRollbackCheckpoint, "started-rollback-checkpoint", group, "started_rollback_checkpoint", "", "durable started-rollback executor checkpoint JSON")
	f.StringConfigVar(&c.startedRollbackOwnerProof, "started-rollback-owner-proof", group, "started_rollback_owner_proof", "", "durable canonical owner-drain proof JSON retained and reloaded on retry")
	f.StringConfigVar(&c.startedRollbackTargetProof, "started-rollback-target-proof", group, "started_rollback_target_proof", "", "durable canonical target-stop proof JSON retained and reloaded on retry")
	f.StringConfigVar(&c.startedRollbackOwnerEvidence, "started-rollback-owner-evidence", group, "started_rollback_owner_evidence", "", "explicit callback-scoped Authority owner evidence retained with no-replace semantics")
	f.StringConfigVar(&c.startedRollbackOwnerIdentity, "started-rollback-owner-identity", group, "started_rollback_owner_identity", "", "explicit owner identity bound into the owner proof")
	f.StringConfigVar(&c.startedRollbackOwnerIncarnation, "started-rollback-owner-incarnation", group, "started_rollback_owner_incarnation", "", "explicit owner incarnation bound into the owner proof")
	f.StringConfigVar(&c.startedRollbackRuntime, "started-rollback-runtime", group, "started_rollback_runtime", "", "explicit Authority/target endpoint, credential and lifecycle-hook descriptor JSON")
	f.StringConfigVar(&c.startedRollbackOperation, "started-rollback-operation", group, "started_rollback_operation", "", "durable operation tuple JSON bound to the started rollback intent")
	f.StringConfigVar(&c.startedRollbackCompletionDirs, "started-rollback-completion-dirs", group, "started_rollback_completion_dirs", "", "JSON map of target member IDs to completion directories")
	f.StringConfigVar(&c.startedRollbackIntentDirs, "started-rollback-intent-dirs", group, "started_rollback_intent_dirs", "", "JSON map of target member IDs to stop-intent directories")
	f.StringConfigVar(&c.startedRollbackTargetIdentity, "started-rollback-target-identity", group, "started_rollback_target_identity", "", "authenticated target identity bound into target proof")
	f.StringConfigVar(&c.startedRollbackPreStopFrontier, "started-rollback-pre-stop-frontier", group, "started_rollback_pre_stop_frontier", "", "SHA-256 frontier digest captured before target stop")
	f.StringConfigVar(&c.startedRollbackControlDirs, "started-rollback-control-dirs", group, "started_rollback_control_dirs", "", "JSON map of target member IDs to retained control-root destinations")
	f.StringConfigVar(&c.startedRollbackControlManifest, "started-rollback-control-manifest", group, "started_rollback_control_manifest", "", "canonical control-copy manifest; written by started-rollback-control and read by control-cluster End")
	f.StringConfigVar(&c.destinationEngine, "destination-engine", group, "destination_engine", "", "target Authority engine")
	f.Uint64ConfigVar(&c.destinationVersion, "destination-version", group, "destination_version", 0, "target Authority engine version")
	f.StringConfigVar(&c.stopCommand, "stop-command", group, "stop_command", "", "JSON argv that stops the old service")
	f.StringConfigVar(&c.fenceCommand, "fence-command", group, "fence_command", "", "JSON argv that fences old writers")
	f.StringConfigVar(&c.startCommand, "start-command", group, "start_command", "", "JSON argv that starts the target")
	f.StringConfigVar(&c.confirmCommand, "confirm-command", group, "confirm_command", "", "JSON argv producing target proof or initialization drain evidence")
	f.StringConfigVar(&c.rollbackCommand, "rollback-command", group, "rollback_command", "", "JSON argv that emits rollback proof")
	f.DurationConfigVar(&c.timeout, "timeout", group, "timeout", 5*time.Minute, "overall operation timeout")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-rollout does not accept positional arguments")
	}
	if c.action == "started-rollback" || c.action == "started-rollback-prepare" || c.action == "started-rollback-owner-proof" || c.action == "started-rollback-target-proof" || c.action == "started-rollback-control" || c.action == "started-rollback-quarantine" || c.action == "started-rollback-end" {
		return c.validateStartedRollbackCLI()
	}
	freshFirstStart := c.destinationEngine == string(clusterauthority.EngineHashiCorpRaft) &&
		c.hashicorpFirstStartRestoreBundle != "" && c.hashicorpFirstStartSeedInventory != "" &&
		c.hashicorpAuthorityDestinationDirs != "" && c.hashicorpAuthorityQuarantineDirs != ""
	if c.hashicorpFirstStartServingHistory && !c.hashicorpFirstStartServingHold {
		return errors.New("hashicorp-first-start-serving-history requires explicit hashicorp-first-start-serving-hold")
	}
	if c.hashicorpFirstStartServingHold && (!freshFirstStart || c.authorityService == "" || c.hashicorpConversionReceipt == "") {
		return errors.New("hashicorp-first-start-serving-hold requires scoped fresh first-start roots and conversion receipt")
	}
	if err := c.validateHashiCorpInitializationTransitionOptions(); err != nil {
		return err
	}
	if c.statePath == "" || c.authoritySource == "" || (!freshFirstStart && c.authorityDestination == "") || c.nativeManifest == "" ||
		c.nativeDestination == "" || (!freshFirstStart && c.authorityQuarantine == "") || c.nativeQuarantine == "" ||
		c.nativeDrainEvidence == "" ||
		c.destinationEngine == "" || c.destinationVersion == 0 || c.timeout <= 0 {
		return errors.New("migration-rollout requires all paths, evidence files, destination engine/version and positive timeout")
	}
	switch c.authorityService {
	case "":
		if c.metaQuiesceEvidence == "" || c.authQuiesceEvidence == "" {
			return errors.New("legacy migration-rollout requires Meta and Auth evidence paths")
		}
	case "meta":
		if c.metaQuiesceEvidence == "" || c.authQuiesceEvidence != "" {
			return errors.New("Meta-scoped migration-rollout requires only Meta evidence path")
		}
	case "auth":
		if c.authQuiesceEvidence == "" || c.metaQuiesceEvidence != "" {
			return errors.New("Auth-scoped migration-rollout requires only Auth evidence path")
		}
	default:
		return errors.New("migration-rollout Authority service must be empty, meta or auth")
	}
	if c.destinationVersion > uint64(^uint32(0)) {
		return errors.New("migration-rollout destination version exceeds uint32")
	}
	if (c.hashicorpFirstStartRestoreBundle == "") != (c.hashicorpFirstStartSeedInventory == "") {
		return errors.New("hashicorp migration-rollout first-start restore bundle and seed inventory must be provided together")
	}
	if (c.hashicorpFirstStartRestoreBundle != "" || c.hashicorpFirstStartSeedInventory != "") && c.hashicorpConversionReceipt == "" {
		return errors.New("hashicorp migration-rollout first-start restore requires a conversion receipt")
	}
	if c.destinationEngine == string(clusterauthority.EngineHashiCorpRaft) &&
		(c.hashicorpTargetManifest == "" || c.hashicorpTargetInventory == "" || c.hashicorpTargetStateDirs == "" || c.hashicorpTargetQuarantine == "") {
		return errors.New("hashicorp migration-rollout requires target manifest, inventory, state directories and quarantine")
	}
	if c.destinationEngine != string(clusterauthority.EngineHashiCorpRaft) && (c.hashicorpConversionReceipt != "" || c.hashicorpFirstStartRestoreBundle != "" || c.hashicorpFirstStartSeedInventory != "" || c.hashicorpAuthorityDestinationDirs != "" || c.hashicorpAuthorityQuarantineDirs != "") {
		return errors.New("hashicorp conversion evidence requires hashicorp-raft destination")
	}
	if c.hashicorpTargetProductionPreflight && (c.hashicorpTargetRuntimeConfigs == "" || !c.hashicorpTargetRuntimeConfigsRequired) {
		return errors.New("hashicorp-target-production-preflight requires hashicorp-target-runtime-configs and hashicorp-target-runtime-configs-required")
	}
	if (c.action == "preflight" || c.action == "step") && c.hashicorpTargetProductionPreflight && c.sourceAuthorityConfig == "" {
		return errors.New("hashicorp-target-production-preflight requires source-authority-config for preflight and step")
	}
	if c.hashicorpSourceCapture != "" {
		if c.destinationEngine != string(clusterauthority.EngineHashiCorpRaft) {
			return errors.New("hashicorp-source-capture requires hashicorp-raft destination")
		}
		if c.hashicorpFirstStartRestoreBundle != "" || c.hashicorpFirstStartSeedInventory != "" {
			if c.authorityService == "" || !c.hashicorpFirstStartServingHold || !c.hashicorpFirstStartServingHistory || c.hashicorpConversionReceipt == "" || !c.hashicorpInitializationTransition {
				return errors.New("hashicorp-source-capture with first-start requires scoped state8 transition, serving hold/history and conversion receipt")
			}
		} else if c.authorityService != "" {
			return errors.New("hashicorp-source-capture requires the legacy unscoped rollout")
		}
	}
	if (c.hashicorpTargetSourceInventory == "") != (c.hashicorpTargetSourceStateDirs == "") {
		return errors.New("hashicorp migration-rollout source inventory and state directories must be provided together")
	}
	return nil
}

func (c *migrationRolloutCommand) Run(...string) error {
	life, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(life, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *migrationRolloutCommand) run(ctx context.Context, out io.Writer) error {
	rollout, err := c.newRollout()
	if err != nil {
		return err
	}
	done := false
	if c.action == "preflight" {
		preflight, err := rollout.Preflight(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(struct {
			Action    string                                   `json:"action"`
			Preflight clusterruntime.MigrationRolloutPreflight `json:"preflight"`
		}{Action: c.action, Preflight: preflight})
	} else if c.action == "started-rollback-prepare" {
		if err := c.prepareStartedRollback(ctx, rollout); err != nil {
			return err
		}
		done = true
	} else if c.action == "started-rollback-owner-proof" {
		if err := c.prepareStartedRollbackOwnerProof(ctx, rollout); err != nil {
			return err
		}
		done = true
	} else if c.action == "started-rollback-target-proof" {
		if err := c.prepareStartedRollbackTargetProof(ctx, rollout); err != nil {
			return err
		}
		done = true
	} else if c.action == "started-rollback-control" {
		if err := c.prepareStartedRollbackControl(ctx, rollout); err != nil {
			return err
		}
		done = true
	} else if c.action == "started-rollback-quarantine" {
		if err := c.prepareStartedRollbackQuarantine(ctx, rollout); err != nil {
			return err
		}
		done = true
	} else if c.action == "started-rollback-end" {
		if err := c.prepareStartedRollbackEnd(ctx, rollout); err != nil {
			return err
		}
		done = true
	} else if c.action == "started-rollback" {
		executor, err := c.newStartedRollbackExecutor(rollout)
		if err != nil {
			return err
		}
		if err := executor.Run(ctx); err != nil {
			return err
		}
		done = true
	} else if c.action == "rollback" {
		if err := rollout.Rollback(ctx); err != nil {
			return err
		}
		done = true
	} else if done, err = rollout.Step(ctx); err != nil {
		return err
	}
	status, exists, err := rollout.Status()
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Action string                                `json:"action"`
		Done   bool                                  `json:"done"`
		Exists bool                                  `json:"exists"`
		Status clusterruntime.MigrationRolloutStatus `json:"status"`
	}{Action: c.action, Done: done, Exists: exists, Status: status})
}

func (c *migrationRolloutCommand) newRollout() (*clusterruntime.MigrationRollout, error) {
	transition, err := c.initializationTransitionConfig()
	if err != nil {
		return nil, err
	}
	var stop, fence, start, confirm, rollback []string
	if c.action != "started-rollback" && c.action != "started-rollback-prepare" && c.action != "started-rollback-owner-proof" && c.action != "started-rollback-target-proof" && c.action != "started-rollback-control" && c.action != "started-rollback-quarantine" && c.action != "started-rollback-end" {
		stop, err = clusterruntime.ParseProcessCommand(c.stopCommand)
		if err != nil {
			return nil, fmt.Errorf("stop-command: %w", err)
		}
		fence, err = clusterruntime.ParseProcessCommand(c.fenceCommand)
		if err != nil {
			return nil, fmt.Errorf("fence-command: %w", err)
		}
		start, err = clusterruntime.ParseProcessCommand(c.startCommand)
		if err != nil {
			return nil, fmt.Errorf("start-command: %w", err)
		}
		confirm, err = clusterruntime.ParseProcessCommand(c.confirmCommand)
		if err != nil {
			return nil, fmt.Errorf("confirm-command: %w", err)
		}
		rollback, err = clusterruntime.ParseProcessCommand(c.rollbackCommand)
		if err != nil {
			return nil, fmt.Errorf("rollback-command: %w", err)
		}
	}
	var targetStateDirs map[string]string
	var targetSourceStateDirs map[string]string
	var authorityDestinationDirs map[string]string
	var authorityQuarantineDirs map[string]string
	var targetRuntimeConfigs map[string]string
	if c.destinationEngine == string(clusterauthority.EngineHashiCorpRaft) {
		targetStateDirs, err = loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.hashicorpTargetStateDirs))
		if err != nil {
			return nil, fmt.Errorf("hashicorp-target-state-dirs: %w", err)
		}
		if c.hashicorpTargetSourceStateDirs != "" {
			targetSourceStateDirs, err = loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.hashicorpTargetSourceStateDirs))
			if err != nil {
				return nil, fmt.Errorf("hashicorp-target-source-state-dirs: %w", err)
			}
		}
		if c.hashicorpAuthorityDestinationDirs != "" {
			authorityDestinationDirs, err = loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.hashicorpAuthorityDestinationDirs))
			if err != nil {
				return nil, fmt.Errorf("hashicorp-authority-destination-dirs: %w", err)
			}
		}
		if c.hashicorpAuthorityQuarantineDirs != "" {
			authorityQuarantineDirs, err = loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.hashicorpAuthorityQuarantineDirs))
			if err != nil {
				return nil, fmt.Errorf("hashicorp-authority-quarantine-dirs: %w", err)
			}
		}
		if c.hashicorpTargetRuntimeConfigs != "" {
			targetRuntimeConfigs, err = loadHashiCorpTargetRuntimeConfigs(conf.ExpandUser(c.hashicorpTargetRuntimeConfigs))
			if err != nil {
				return nil, fmt.Errorf("hashicorp-target-runtime-configs: %w", err)
			}
		}
	}
	var sourceQuorumPreflight func(context.Context, clusterauthority.AuthorityMigrationManifest) error
	if c.sourceAuthorityConfig != "" {
		sourceQuorumPreflight = c.checkSourceAuthorityQuorum
	}
	return clusterruntime.NewMigrationRollout(clusterruntime.MigrationRolloutConfig{
		AuthorityService: c.authorityService,
		StatePath:        conf.ExpandUser(c.statePath), AuthoritySourceDirectory: conf.ExpandUser(c.authoritySource),
		AuthorityDestinationDirectory: conf.ExpandUser(c.authorityDestination), NativeManifestPath: conf.ExpandUser(c.nativeManifest),
		NativeDestinationDirectory: conf.ExpandUser(c.nativeDestination), AuthorityQuarantineDirectory: conf.ExpandUser(c.authorityQuarantine),
		NativeQuarantineDirectory: conf.ExpandUser(c.nativeQuarantine),
		MetaQuiesceEvidencePath:   conf.ExpandUser(c.metaQuiesceEvidence), AuthQuiesceEvidencePath: conf.ExpandUser(c.authQuiesceEvidence),
		NativeDrainEvidencePath:     conf.ExpandUser(c.nativeDrainEvidence),
		HashiCorpTargetManifestPath: conf.ExpandUser(c.hashicorpTargetManifest), HashiCorpTargetInventoryPath: conf.ExpandUser(c.hashicorpTargetInventory),
		HashiCorpStartedRollbackPlanPath: conf.ExpandUser(c.hashicorpStartedRollbackPlan), HashiCorpMembershipPlanPath: conf.ExpandUser(c.hashicorpMembershipPlan),
		HashiCorpConversionReceiptPath:           conf.ExpandUser(c.hashicorpConversionReceipt),
		HashiCorpFirstStartRestoreBundlePath:     conf.ExpandUser(c.hashicorpFirstStartRestoreBundle),
		HashiCorpFirstStartSeedInventoryPath:     conf.ExpandUser(c.hashicorpFirstStartSeedInventory),
		HashiCorpFirstStartServingHold:           c.hashicorpFirstStartServingHold,
		HashiCorpFirstStartServingHistory:        c.hashicorpFirstStartServingHistory,
		HashiCorpInitializationTransition:        transition,
		HashiCorpTargetStateDirectories:          targetStateDirs,
		HashiCorpAuthorityDestinationDirectories: authorityDestinationDirs,
		HashiCorpAuthorityQuarantineDirectories:  authorityQuarantineDirs,
		HashiCorpTargetRuntimeConfigPaths:        targetRuntimeConfigs,
		HashiCorpTargetRuntimeConfigsRequired:    c.hashicorpTargetRuntimeConfigsRequired,
		HashiCorpTargetProductionPreflight:       c.hashicorpTargetProductionPreflight,
		SourceQuorumPreflight:                    sourceQuorumPreflight,
		HashiCorpTargetSourceInventoryPath:       conf.ExpandUser(c.hashicorpTargetSourceInventory), HashiCorpTargetSourceStateDirectories: targetSourceStateDirs,
		HashiCorpSourceMembershipEvidencePath: conf.ExpandUser(c.hashicorpSourceMembership),
		HashiCorpSourceCapturePath:            conf.ExpandUser(c.hashicorpSourceCapture),
		HashiCorpTargetQuarantineDirectory:    conf.ExpandUser(c.hashicorpTargetQuarantine),
		Destination:                           clusterauthority.MigrationEngine{Engine: clusterauthority.EngineID(c.destinationEngine), Version: uint32(c.destinationVersion)},
		StopCommand:                           stop, FenceCommand: fence, StartCommand: start, ConfirmCommand: confirm,
		RollbackCommand: rollback, OperationTimeout: c.timeout, StartedRollbackRuntime: c.action == "started-rollback" || c.action == "started-rollback-prepare" || c.action == "started-rollback-owner-proof" || c.action == "started-rollback-target-proof" || c.action == "started-rollback-control" || c.action == "started-rollback-quarantine" || c.action == "started-rollback-end",
	})
}

// checkSourceAuthorityQuorum is a read-only source gate used by the rollout
// coordinator before the first StopCommand. It reuses the serving-drain
// preflight probes and quorum-backed leader read, but pins every answer to the
// source cluster and consensus engine recorded in the migration manifest. No
// drain, migration or serving mutation is issued.
func (c *migrationRolloutCommand) checkSourceAuthorityQuorum(ctx context.Context, manifest clusterauthority.AuthorityMigrationManifest) error {
	if c.sourceAuthorityConfig == "" {
		return errors.New("source Authority quorum preflight requires --source-authority-config")
	}
	if manifest.Source.ClusterID == "" || manifest.Source.Engine == "" {
		return errors.New("source Authority quorum preflight requires a complete migration source identity")
	}
	configPath := conf.ExpandUser(c.sourceAuthorityConfig)
	cfg, err := cluster.LoadConfig(configPath)
	if err != nil {
		return fmt.Errorf("load source Authority admin config: %w", err)
	}
	if cfg.Role != "admin" {
		return errors.New("source Authority quorum preflight requires admin credentials")
	}
	command := &servingDrainCommand{config: configPath}
	endpoints, err := command.endpoints(cfg)
	if err != nil {
		return fmt.Errorf("resolve source Authority endpoints: %w", err)
	}
	result := evaluateServingDrainPreflight(ctx, cfg, endpoints, servingDrainPreflightOptions{
		ExpectedClusterID: manifest.Source.ClusterID,
		ExpectedEngine:    string(manifest.Source.Engine),
		IgnoreDrainPolicy: true,
	})
	if failed := servingDrainPreflightFailedChecks(result); len(failed) != 0 {
		return fmt.Errorf("source Authority quorum preflight refused: %v", failed)
	}
	return nil
}

func loadHashiCorpTargetStateDirectories(path string) (map[string]string, error) {
	return loadHashiCorpTargetStringMap(path, "state directory")
}

func loadHashiCorpTargetRuntimeConfigs(path string) (map[string]string, error) {
	return loadHashiCorpTargetStringMap(path, "target runtime config")
}

func loadHashiCorpTargetStringMap(path, label string) (map[string]string, error) {
	if err := rejectServerPathSymlinks(path); err != nil {
		return nil, fmt.Errorf("%s map path: %w", label, err)
	}
	raw, err := readServerBoundedRegularFile(path, 64<<10, label+" map must be a bounded regular file")
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var directories map[string]string
	if err := decoder.Decode(&directories); err != nil {
		return nil, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%s map has trailing data", label)
	}
	if len(directories) == 0 {
		return nil, fmt.Errorf("%s map is empty", label)
	}
	for node, directory := range directories {
		if node == "" || directory == "" {
			return nil, fmt.Errorf("%s map contains an empty node or path", label)
		}
	}
	canonical, err := json.Marshal(directories)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, fmt.Errorf("%s map is not canonical JSON", label)
	}
	return directories, nil
}

// validateHashiCorpInitializationTransitionOptions keeps the new lane explicit.
// Supplying credentials or artifact paths alone cannot upgrade a historical
// rollout, and the complete serving-history policy must exist before Start.
func (c *migrationRolloutCommand) validateHashiCorpInitializationTransitionOptions() error {
	fields := []struct{ name, value string }{
		{"hashicorp-initialization-source-image", c.hashicorpInitializationSourceImage},
		{"hashicorp-activation-intent", c.hashicorpActivationIntent},
		{"hashicorp-initialization-proof", c.hashicorpInitializationProof},
		{"hashicorp-serving-release-plan", c.hashicorpServingReleasePlan},
		{"hashicorp-initialization-endpoints", c.hashicorpInitializationEndpoints},
		{"hashicorp-initialization-admin-config", c.hashicorpInitializationAdminConfig},
	}
	if !c.hashicorpInitializationTransition {
		for _, field := range fields {
			if field.value != "" {
				return fmt.Errorf("%s requires explicit hashicorp-initialization-transition", field.name)
			}
		}
		return nil
	}
	if !c.hashicorpFirstStartServingHold || !c.hashicorpFirstStartServingHistory ||
		(c.authorityService != "meta" && c.authorityService != "auth") ||
		c.destinationEngine != string(clusterauthority.EngineHashiCorpRaft) ||
		strings.TrimSpace(c.hashicorpFirstStartRestoreBundle) == "" || strings.TrimSpace(c.hashicorpFirstStartSeedInventory) == "" ||
		strings.TrimSpace(c.hashicorpAuthorityDestinationDirs) == "" || strings.TrimSpace(c.hashicorpAuthorityQuarantineDirs) == "" ||
		strings.TrimSpace(c.hashicorpConversionReceipt) == "" {
		return errors.New("hashicorp-initialization-transition requires scoped fresh first-start roots, conversion receipt, explicit serving hold and serving history")
	}
	for _, field := range fields {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("hashicorp-initialization-transition requires %s", field.name)
		}
	}
	return nil
}

func (c *migrationRolloutCommand) initializationTransitionConfig() (*clusterruntime.MigrationHashiCorpInitializationTransitionConfig, error) {
	if err := c.validateHashiCorpInitializationTransitionOptions(); err != nil {
		return nil, err
	}
	if !c.hashicorpInitializationTransition {
		return nil, nil
	}
	endpoints, err := loadHashiCorpInitializationEndpoints(conf.ExpandUser(c.hashicorpInitializationEndpoints))
	if err != nil {
		return nil, fmt.Errorf("hashicorp-initialization-endpoints: %w", err)
	}
	adminPath := conf.ExpandUser(c.hashicorpInitializationAdminConfig)
	if err := rejectServerPathSymlinks(adminPath); err != nil {
		return nil, fmt.Errorf("hashicorp-initialization-admin-config path: %w", err)
	}
	admin, err := cluster.LoadConfig(adminPath)
	if err != nil {
		return nil, fmt.Errorf("hashicorp-initialization-admin-config: %w", err)
	}
	if admin.Role != "admin" {
		return nil, errors.New("hashicorp-initialization-admin-config requires admin credentials")
	}
	rpc := admin.RPCConfig()
	// The authenticated control identity is the service, not a Raft member ID.
	rpc.NodeID = c.authorityService
	rpc.MaxMessageBytes = 64 << 20
	return &clusterruntime.MigrationHashiCorpInitializationTransitionConfig{
		SourceImageDirectory:   conf.ExpandUser(c.hashicorpInitializationSourceImage),
		ActivationIntentPath:   conf.ExpandUser(c.hashicorpActivationIntent),
		ProofPath:              conf.ExpandUser(c.hashicorpInitializationProof),
		ServingReleasePlanPath: conf.ExpandUser(c.hashicorpServingReleasePlan),
		Endpoints:              endpoints, RPC: rpc,
	}, nil
}

func loadHashiCorpInitializationEndpoints(path string) (map[string]string, error) {
	if err := rejectServerPathSymlinks(path); err != nil {
		return nil, fmt.Errorf("initialization endpoint map path: %w", err)
	}
	raw, err := readServerBoundedRegularFile(path, 64<<10, "initialization endpoint map must be a bounded regular file")
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var endpoints map[string]string
	if err := decoder.Decode(&endpoints); err != nil {
		return nil, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, errors.New("initialization endpoint map has trailing data")
	}
	if len(endpoints) == 0 {
		return nil, errors.New("initialization endpoint map is empty")
	}
	for node, endpoint := range endpoints {
		parsed, err := url.Parse(endpoint)
		if node == "" || err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.Hostname() == "" || parsed.User != nil ||
			parsed.Opaque != "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.RawFragment != "" || parsed.RawPath != "" ||
			(parsed.Path != "" && parsed.Path != "/") {
			return nil, errors.New("initialization endpoint values must be HTTP(S) origins without credentials, query, fragment or control path")
		}
	}
	canonical, err := json.Marshal(endpoints)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, errors.New("initialization endpoint map is not canonical JSON")
	}
	return endpoints, nil
}
