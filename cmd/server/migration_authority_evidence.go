package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// migrationAuthorityEvidenceCommand promotes a completed, already-started
// HashiCorp target into the fixed Authority conversion evidence paths. It is
// separate from the seed executor: Node.Start must first turn every
// initializing member into a completed state before this command publishes
// receipt, inventory and target evidence.
type migrationAuthorityEvidenceCommand struct {
	action string

	authorityDestination string
	targetManifest       string
	conversionReceipt    string
	targetStateDirs      string
	inventory            string
}

func (c *migrationAuthorityEvidenceCommand) Init(args ...string) error {
	if len(args) == 0 || args[0] != "promote" {
		return errors.New("server migration-authority-evidence requires promote")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-evidence promote", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority_evidence"
	f.StringConfigVar(&c.authorityDestination, "authority-destination", group, "authority_destination", "", "prepared Authority destination directory")
	f.StringConfigVar(&c.targetManifest, "target-manifest", group, "target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.conversionReceipt, "conversion-receipt", group, "conversion_receipt", "", "bound weighted-to-HashiCorp conversion receipt JSON")
	f.StringConfigVar(&c.targetStateDirs, "target-state-dirs", group, "target_state_dirs", "", "canonical JSON map of started HashiCorp member IDs to state directories")
	f.StringConfigVar(&c.inventory, "inventory", group, "inventory", "", "canonical completed target inventory JSON to publish")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-evidence does not accept positional arguments")
	}
	if c.authorityDestination == "" || c.targetManifest == "" || c.conversionReceipt == "" || c.targetStateDirs == "" || c.inventory == "" {
		return errors.New("migration-authority-evidence requires Authority destination, target manifest, conversion receipt, target state dirs and inventory")
	}
	return nil
}

func (c *migrationAuthorityEvidenceCommand) Run(...string) error {
	return c.run(os.Stdout)
}

func (c *migrationAuthorityEvidenceCommand) run(output io.Writer) error {
	destination := conf.ExpandUser(c.authorityDestination)
	authorityManifest, err := authority.LoadAuthorityMigrationManifest(destination)
	if err != nil {
		return fmt.Errorf("authority manifest: %w", err)
	}
	target, err := authority.LoadHashiCorpTargetManifest(conf.ExpandUser(c.targetManifest))
	if err != nil {
		return fmt.Errorf("target manifest: %w", err)
	}
	receiptPath := conf.ExpandUser(c.conversionReceipt)
	receipt, err := authority.LoadAuthorityConversionReceipt(receiptPath)
	if err != nil {
		return fmt.Errorf("conversion receipt: %w", err)
	}
	if err := authority.ValidateAuthorityConversionReceiptForTarget(receipt, authorityManifest, target); err != nil {
		return fmt.Errorf("conversion receipt: %w", err)
	}
	directories, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.targetStateDirs))
	if err != nil {
		return fmt.Errorf("target-state-dirs: %w", err)
	}
	// InspectHashiCorpTargetState requires completed markers and non-empty
	// stores. It rejects initializing or partial member state before publish.
	inventory, err := authority.InspectHashiCorpTargetState(target, directories, time.Now().UTC())
	if err != nil {
		return fmt.Errorf("inspect completed target state: %w", err)
	}
	inventoryPath := conf.ExpandUser(c.inventory)
	if _, statErr := os.Lstat(inventoryPath); statErr == nil {
		existing, loadErr := authority.LoadHashiCorpTargetStateInventory(inventoryPath, target)
		if loadErr != nil {
			return fmt.Errorf("load existing completed target inventory: %w", loadErr)
		}
		if validateErr := authority.ValidateHashiCorpTargetState(target, existing, directories); validateErr != nil {
			return fmt.Errorf("existing completed target inventory drifted: %w", validateErr)
		}
		inventory = existing
	} else if errors.Is(statErr, os.ErrNotExist) {
		if err := authority.PublishHashiCorpTargetStateInventory(inventoryPath, target, inventory); err != nil {
			return fmt.Errorf("publish completed target inventory: %w", err)
		}
	} else {
		return fmt.Errorf("inspect completed target inventory path: %w", statErr)
	}
	if err := authority.PublishHashiCorpConversionEvidence(destination, authorityManifest, target, receiptPath, inventoryPath); err != nil {
		return fmt.Errorf("promote conversion evidence: %w", err)
	}
	return json.NewEncoder(output).Encode(struct {
		Action       string `json:"action"`
		Members      int    `json:"members"`
		MigrationID  string `json:"migration_id"`
		TargetDigest string `json:"target_digest"`
	}{Action: c.action, Members: len(inventory.Members), MigrationID: inventory.MigrationID, TargetDigest: inventory.TargetDigest})
}
