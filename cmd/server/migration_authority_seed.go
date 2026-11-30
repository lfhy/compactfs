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

// migrationAuthoritySeedCommand exposes the offline weighted-to-HashiCorp
// seed executor. It never starts Raft or changes a serving process.
type migrationAuthoritySeedCommand struct {
	action string

	authoritySource   string
	targetManifest    string
	sourceFenceID     string
	sourceMembership  string
	conversionReceipt string
	imageDirectory    string
	destinationDirs   string
	quarantine        string
	inventory         string
}

func (c *migrationAuthoritySeedCommand) Init(args ...string) error {
	if len(args) == 0 || args[0] != "prepare" {
		return errors.New("server migration-authority-seed requires prepare")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-seed prepare", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority_seed"
	f.StringConfigVar(&c.authoritySource, "authority-source", group, "authority_source", "", "已停止且带 migration manifest 的 source Authority 目录")
	f.StringConfigVar(&c.targetManifest, "target-manifest", group, "target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.sourceFenceID, "source-fence-id", group, "source_fence_id", "", "source Authority durable migration fence ID")
	f.StringConfigVar(&c.sourceMembership, "source-membership", group, "source_membership", "", "weighted source membership evidence JSON")
	f.StringConfigVar(&c.conversionReceipt, "conversion-receipt", group, "conversion_receipt", "", "optional canonical weighted-to-HashiCorp conversion receipt JSON")
	f.StringConfigVar(&c.imageDirectory, "image-directory", group, "image_directory", "", "validated CPFSAIM1 snapshot image directory")
	f.StringConfigVar(&c.destinationDirs, "destination-state-dirs", group, "destination_state_dirs", "", "canonical JSON map of target member IDs to fresh state directories")
	f.StringConfigVar(&c.quarantine, "quarantine", group, "quarantine", "", "quarantine directory for failed or partial seed state")
	f.StringConfigVar(&c.inventory, "inventory", group, "inventory", "", "optional canonical seed inventory JSON")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-seed does not accept positional arguments")
	}
	if c.authoritySource == "" || c.targetManifest == "" || c.sourceFenceID == "" ||
		c.imageDirectory == "" || c.destinationDirs == "" || c.quarantine == "" {
		return errors.New("migration-authority-seed requires authority source, target manifest, source fence, image, destination state dirs and quarantine")
	}
	return nil
}

func (c *migrationAuthoritySeedCommand) Run(...string) error {
	return c.run(os.Stdout)
}

func (c *migrationAuthoritySeedCommand) run(output io.Writer) error {
	sourceDirectory := conf.ExpandUser(c.authoritySource)
	authorityManifest, err := authority.LoadAuthorityMigrationManifest(sourceDirectory)
	if err != nil {
		return fmt.Errorf("authority manifest: %w", err)
	}
	target, err := authority.LoadHashiCorpTargetManifest(conf.ExpandUser(c.targetManifest))
	if err != nil {
		return fmt.Errorf("target manifest: %w", err)
	}
	destinations, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.destinationDirs))
	if err != nil {
		return fmt.Errorf("destination-state-dirs: %w", err)
	}
	inventory, err := authority.PrepareHashiCorpAuthoritySeed(authority.HashiCorpAuthoritySeedSpec{
		Authority: authorityManifest, Target: target, SourceDirectory: sourceDirectory,
		SourceFenceID: c.sourceFenceID, SourceMembershipPath: conf.ExpandUser(c.sourceMembership), ConversionReceiptPath: conf.ExpandUser(c.conversionReceipt),
		ImageDir: conf.ExpandUser(c.imageDirectory), Destinations: destinations,
		Quarantine: conf.ExpandUser(c.quarantine), Inventory: conf.ExpandUser(c.inventory),
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(struct {
		Action       string `json:"action"`
		Members      int    `json:"members"`
		MigrationID  string `json:"migration_id"`
		TargetDigest string `json:"target_digest"`
	}{Action: c.action, Members: len(inventory.Members), MigrationID: inventory.MigrationID, TargetDigest: inventory.TargetDigest})
}
