package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// migrationTargetStateCommand exposes the offline HashiCorp member-state
// transfer boundary. It does not own a service process and never starts Raft.
type migrationTargetStateCommand struct {
	action string

	targetManifest       string
	sourceInventory      string
	sourceStateDirs      string
	destinationStateDirs string
	destinationInventory string
	quarantine           string
}

func (c *migrationTargetStateCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "transfer" && args[0] != "rollback") {
		return errors.New("server migration-target-state requires transfer or rollback")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-target-state "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_target_state"
	f.StringConfigVar(&c.targetManifest, "target-manifest", group, "target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.sourceInventory, "source-inventory", group, "source_inventory", "", "canonical source member-state inventory JSON")
	f.StringConfigVar(&c.sourceStateDirs, "source-state-dirs", group, "source_state_dirs", "", "canonical JSON map of source member IDs to state directories")
	f.StringConfigVar(&c.destinationStateDirs, "destination-state-dirs", group, "destination_state_dirs", "", "canonical JSON map of destination member IDs to state directories")
	f.StringConfigVar(&c.destinationInventory, "destination-inventory", group, "destination_inventory", "", "destination member-state inventory JSON")
	f.StringConfigVar(&c.quarantine, "quarantine", group, "quarantine", "", "rollback quarantine directory")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-target-state does not accept positional arguments")
	}
	if c.targetManifest == "" || c.destinationStateDirs == "" {
		return errors.New("migration-target-state requires target manifest and destination state directories")
	}
	if c.action == "transfer" && (c.sourceInventory == "" || c.sourceStateDirs == "" || c.destinationInventory == "") {
		return errors.New("migration-target-state transfer requires source inventory, source state directories and destination inventory")
	}
	if c.action == "rollback" && (c.destinationInventory == "" || c.quarantine == "") {
		return errors.New("migration-target-state rollback requires destination inventory and quarantine")
	}
	return nil
}

func (c *migrationTargetStateCommand) Run(...string) error {
	return c.run(os.Stdout)
}

func (c *migrationTargetStateCommand) run(output io.Writer) error {
	targetManifest := conf.ExpandUser(c.targetManifest)
	destinationDirs, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.destinationStateDirs))
	if err != nil {
		return fmt.Errorf("destination-state-dirs: %w", err)
	}
	result := struct {
		Action       string `json:"action"`
		Members      int    `json:"members,omitempty"`
		MigrationID  string `json:"migration_id,omitempty"`
		TargetDigest string `json:"target_digest,omitempty"`
		Quarantined  bool   `json:"quarantined,omitempty"`
	}{Action: c.action}
	switch c.action {
	case "transfer":
		sourceDirs, loadErr := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.sourceStateDirs))
		if loadErr != nil {
			return fmt.Errorf("source-state-dirs: %w", loadErr)
		}
		inventory, transferErr := authority.ExecuteHashiCorpTargetStateMigration(
			targetManifest, conf.ExpandUser(c.sourceInventory), sourceDirs, destinationDirs,
			conf.ExpandUser(c.destinationInventory))
		if transferErr != nil {
			return transferErr
		}
		result.Members, result.MigrationID, result.TargetDigest = len(inventory.Members), inventory.MigrationID, inventory.TargetDigest
	case "rollback":
		if err := authority.RollbackHashiCorpTargetStateMigration(
			targetManifest, conf.ExpandUser(c.destinationInventory), destinationDirs, conf.ExpandUser(c.quarantine)); err != nil {
			return err
		}
		result.Quarantined = true
	}
	return json.NewEncoder(output).Encode(result)
}
