package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// migrationRolloutCommand is the operator CLI for the shared durable
// coordinator. It has no service process ownership: every lifecycle action is
// an explicit direct argv supplied by the operator.
type migrationRolloutCommand struct {
	authorityService                  string
	hashicorpFirstStartServingHold    bool
	hashicorpFirstStartServingHistory bool
	action                            string

	statePath, authoritySource, authorityDestination                                                                     string
	nativeManifest, nativeDestination                                                                                    string
	authorityQuarantine, nativeQuarantine                                                                                string
	metaQuiesceEvidence, authQuiesceEvidence, nativeDrainEvidence                                                        string
	hashicorpTargetManifest, hashicorpTargetInventory, hashicorpTargetStateDirs                                          string
	hashicorpAuthorityDestinationDirs                                                                                    string
	hashicorpAuthorityQuarantineDirs                                                                                     string
	hashicorpConversionReceipt                                                                                           string
	hashicorpFirstStartRestoreBundle, hashicorpFirstStartSeedInventory                                                   string
	hashicorpTargetSourceInventory, hashicorpTargetSourceStateDirs, hashicorpSourceMembership, hashicorpTargetQuarantine string
	destinationEngine                                                                                                    string
	destinationVersion                                                                                                   uint64
	stopCommand, fenceCommand, startCommand                                                                              string
	confirmCommand, rollbackCommand                                                                                      string
	timeout                                                                                                              time.Duration
}

func (c *migrationRolloutCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "step" && args[0] != "rollback") {
		return errors.New("server migration-rollout requires step or rollback")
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
	f.StringConfigVar(&c.hashicorpAuthorityDestinationDirs, "hashicorp-authority-destination-dirs", group, "hashicorp_authority_destination_dirs", "", "JSON map of HashiCorp member IDs to prepared Authority runtime directories")
	f.StringConfigVar(&c.hashicorpAuthorityQuarantineDirs, "hashicorp-authority-quarantine-dirs", group, "hashicorp_authority_quarantine_dirs", "", "JSON map of HashiCorp member IDs to Authority runtime quarantine directories")
	f.StringConfigVar(&c.hashicorpTargetSourceInventory, "hashicorp-target-source-inventory", group, "hashicorp_target_source_inventory", "", "canonical source HashiCorp state inventory JSON for transfer")
	f.StringConfigVar(&c.hashicorpFirstStartRestoreBundle, "hashicorp-first-start-restore-bundle", group, "hashicorp_first_start_restore_bundle", "", "offline HashiCorp first-start restore bundle JSON")
	f.StringConfigVar(&c.hashicorpFirstStartSeedInventory, "hashicorp-first-start-seed-inventory", group, "hashicorp_first_start_seed_inventory", "", "offline HashiCorp first-start seed inventory JSON")
	f.BoolConfigVar(&c.hashicorpFirstStartServingHold, "hashicorp-first-start-serving-hold", group, "hashicorp_first_start_serving_hold", false, "stage first-start services behind required holds; complete transition authorization remains required")
	f.BoolConfigVar(&c.hashicorpFirstStartServingHistory, "hashicorp-first-start-serving-history", group, "hashicorp_first_start_serving_history", false, "require durable pre-start serving history and grant intent; requires serving hold")
	f.StringConfigVar(&c.hashicorpTargetSourceStateDirs, "hashicorp-target-source-state-dirs", group, "hashicorp_target_source_state_dirs", "", "JSON map of source HashiCorp member IDs to state directories")
	f.StringConfigVar(&c.hashicorpSourceMembership, "hashicorp-source-membership", group, "hashicorp_source_membership", "", "weighted source membership evidence JSON required for weighted-to-HashiCorp rollout")
	f.StringConfigVar(&c.hashicorpTargetQuarantine, "hashicorp-target-quarantine", group, "hashicorp_target_quarantine", "", "HashiCorp target-state rollback quarantine directory")
	f.StringConfigVar(&c.destinationEngine, "destination-engine", group, "destination_engine", "", "target Authority engine")
	f.Uint64ConfigVar(&c.destinationVersion, "destination-version", group, "destination_version", 0, "target Authority engine version")
	f.StringConfigVar(&c.stopCommand, "stop-command", group, "stop_command", "", "JSON argv that stops the old service")
	f.StringConfigVar(&c.fenceCommand, "fence-command", group, "fence_command", "", "JSON argv that fences old writers")
	f.StringConfigVar(&c.startCommand, "start-command", group, "start_command", "", "JSON argv that starts the target")
	f.StringConfigVar(&c.confirmCommand, "confirm-command", group, "confirm_command", "", "JSON argv that emits target proof")
	f.StringConfigVar(&c.rollbackCommand, "rollback-command", group, "rollback_command", "", "JSON argv that emits rollback proof")
	f.DurationConfigVar(&c.timeout, "timeout", group, "timeout", 5*time.Minute, "overall operation timeout")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-rollout does not accept positional arguments")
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
	if c.action == "rollback" {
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
	stop, err := clusterruntime.ParseProcessCommand(c.stopCommand)
	if err != nil {
		return nil, fmt.Errorf("stop-command: %w", err)
	}
	fence, err := clusterruntime.ParseProcessCommand(c.fenceCommand)
	if err != nil {
		return nil, fmt.Errorf("fence-command: %w", err)
	}
	start, err := clusterruntime.ParseProcessCommand(c.startCommand)
	if err != nil {
		return nil, fmt.Errorf("start-command: %w", err)
	}
	confirm, err := clusterruntime.ParseProcessCommand(c.confirmCommand)
	if err != nil {
		return nil, fmt.Errorf("confirm-command: %w", err)
	}
	rollback, err := clusterruntime.ParseProcessCommand(c.rollbackCommand)
	if err != nil {
		return nil, fmt.Errorf("rollback-command: %w", err)
	}
	var targetStateDirs map[string]string
	var targetSourceStateDirs map[string]string
	var authorityDestinationDirs map[string]string
	var authorityQuarantineDirs map[string]string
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
		HashiCorpConversionReceiptPath:           conf.ExpandUser(c.hashicorpConversionReceipt),
		HashiCorpFirstStartRestoreBundlePath:     conf.ExpandUser(c.hashicorpFirstStartRestoreBundle),
		HashiCorpFirstStartSeedInventoryPath:     conf.ExpandUser(c.hashicorpFirstStartSeedInventory),
		HashiCorpFirstStartServingHold:           c.hashicorpFirstStartServingHold,
		HashiCorpFirstStartServingHistory:        c.hashicorpFirstStartServingHistory,
		HashiCorpTargetStateDirectories:          targetStateDirs,
		HashiCorpAuthorityDestinationDirectories: authorityDestinationDirs,
		HashiCorpAuthorityQuarantineDirectories:  authorityQuarantineDirs,
		HashiCorpTargetSourceInventoryPath:       conf.ExpandUser(c.hashicorpTargetSourceInventory), HashiCorpTargetSourceStateDirectories: targetSourceStateDirs,
		HashiCorpSourceMembershipEvidencePath: conf.ExpandUser(c.hashicorpSourceMembership),
		HashiCorpTargetQuarantineDirectory:    conf.ExpandUser(c.hashicorpTargetQuarantine),
		Destination:                           clusterauthority.MigrationEngine{Engine: clusterauthority.EngineID(c.destinationEngine), Version: uint32(c.destinationVersion)},
		StopCommand:                           stop, FenceCommand: fence, StartCommand: start, ConfirmCommand: confirm,
		RollbackCommand: rollback, OperationTimeout: c.timeout,
	})
}

func loadHashiCorpTargetStateDirectories(path string) (map[string]string, error) {
	if err := rejectServerPathSymlinks(path); err != nil {
		return nil, fmt.Errorf("state directory map path: %w", err)
	}
	raw, err := readServerBoundedRegularFile(path, 64<<10, "state directory map must be a bounded regular file")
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
		return nil, errors.New("state directory map has trailing data")
	}
	if len(directories) == 0 {
		return nil, errors.New("state directory map is empty")
	}
	for node, directory := range directories {
		if node == "" || directory == "" {
			return nil, errors.New("state directory map contains an empty node or path")
		}
	}
	canonical, err := json.Marshal(directories)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, errors.New("state directory map is not canonical JSON")
	}
	return directories, nil
}
