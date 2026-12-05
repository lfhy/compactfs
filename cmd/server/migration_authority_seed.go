package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// migrationAuthoritySeedCommand exposes the offline weighted-to-HashiCorp
// seed executor and its sidecar publication step. It never starts Raft or
// changes a serving process.
type migrationAuthoritySeedCommand struct {
	action string

	authoritySource   string
	targetManifest    string
	sourceFenceID     string
	sourceMembership  string
	sourceCapture     string
	conversionReceipt string
	imageDirectory    string
	destinationDirs   string
	quarantine        string
	inventory         string
	bundle            string
}

func (c *migrationAuthoritySeedCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "prepare" && args[0] != "rollback" && args[0] != "sidecar") {
		return errors.New("server migration-authority-seed requires prepare, rollback or sidecar")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-seed "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority_seed"
	f.StringConfigVar(&c.authoritySource, "authority-source", group, "authority_source", "", "已停止且带 migration manifest 的 source Authority 目录")
	f.StringConfigVar(&c.targetManifest, "target-manifest", group, "target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.sourceFenceID, "source-fence-id", group, "source_fence_id", "", "source Authority durable migration fence ID")
	f.StringConfigVar(&c.sourceMembership, "source-membership", group, "source_membership", "", "weighted source membership evidence JSON")
	f.StringConfigVar(&c.sourceCapture, "source-capture", group, "source_capture", "", "optional canonical weighted source capture JSON")
	f.StringConfigVar(&c.conversionReceipt, "conversion-receipt", group, "conversion_receipt", "", "optional canonical weighted-to-HashiCorp conversion receipt JSON")
	f.StringConfigVar(&c.imageDirectory, "image-directory", group, "image_directory", "", "validated CPFSAIM1 snapshot image directory")
	f.StringConfigVar(&c.destinationDirs, "destination-state-dirs", group, "destination_state_dirs", "", "canonical JSON map of target member IDs to fresh state directories")
	f.StringConfigVar(&c.quarantine, "quarantine", group, "quarantine", "", "quarantine directory for failed or partial seed state")
	f.StringConfigVar(&c.inventory, "inventory", group, "inventory", "", "optional canonical seed inventory JSON")
	f.StringConfigVar(&c.bundle, "bundle", group, "bundle", "", "canonical all-member first-start restore bundle JSON")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-seed does not accept positional arguments")
	}
	if c.targetManifest == "" || c.destinationDirs == "" {
		return errors.New("migration-authority-seed requires target manifest and destination state dirs")
	}
	if c.action != "sidecar" && c.quarantine == "" {
		return errors.New("migration-authority-seed prepare or rollback requires quarantine")
	}
	if c.action == "prepare" && (c.authoritySource == "" || c.sourceFenceID == "" || c.imageDirectory == "") {
		return errors.New("migration-authority-seed prepare requires authority source, source fence and image")
	}
	if c.action == "rollback" && c.inventory == "" {
		return errors.New("migration-authority-seed rollback requires seed inventory")
	}
	if c.action == "sidecar" && (c.authoritySource == "" || c.conversionReceipt == "" || c.inventory == "" || c.bundle == "") {
		return errors.New("migration-authority-seed sidecar requires authority source, conversion receipt, seed inventory and bundle")
	}
	if c.action == "rollback" {
		if value, name := firstSeedActionOption(map[string]string{
			"authority-source": c.authoritySource, "source-fence-id": c.sourceFenceID,
			"source-membership": c.sourceMembership, "source-capture": c.sourceCapture,
			"conversion-receipt": c.conversionReceipt, "image-directory": c.imageDirectory,
			"bundle": c.bundle,
		}); value != "" {
			return fmt.Errorf("migration-authority-seed rollback does not accept --%s", name)
		}
	}
	if c.action == "sidecar" {
		if value, name := firstSeedActionOption(map[string]string{
			"source-fence-id": c.sourceFenceID, "source-membership": c.sourceMembership,
			"source-capture": c.sourceCapture, "image-directory": c.imageDirectory,
			"quarantine": c.quarantine,
		}); value != "" {
			return fmt.Errorf("migration-authority-seed sidecar does not accept --%s", name)
		}
	}
	if c.action == "prepare" && c.bundle != "" {
		return errors.New("migration-authority-seed prepare does not accept --bundle")
	}
	return nil
}

func firstSeedActionOption(options map[string]string) (string, string) {
	for _, name := range []string{"authority-source", "source-fence-id", "source-membership", "source-capture", "conversion-receipt", "image-directory", "bundle", "quarantine"} {
		if value := options[name]; value != "" {
			return value, name
		}
	}
	return "", ""
}

func (c *migrationAuthoritySeedCommand) Run(...string) error {
	return c.run(os.Stdout)
}

func (c *migrationAuthoritySeedCommand) run(output io.Writer) error {
	target, err := authority.LoadHashiCorpTargetManifest(conf.ExpandUser(c.targetManifest))
	if err != nil {
		return fmt.Errorf("target manifest: %w", err)
	}
	destinations, err := loadHashiCorpTargetStateDirectories(conf.ExpandUser(c.destinationDirs))
	if err != nil {
		return fmt.Errorf("destination-state-dirs: %w", err)
	}
	if c.action == "rollback" {
		if err := authority.RollbackHashiCorpAuthoritySeedState(conf.ExpandUser(c.targetManifest), conf.ExpandUser(c.inventory), destinations, conf.ExpandUser(c.quarantine)); err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(struct {
			Action       string `json:"action"`
			Members      int    `json:"members"`
			MigrationID  string `json:"migration_id"`
			TargetDigest string `json:"target_digest"`
		}{Action: c.action, Members: len(target.Members), MigrationID: target.MigrationID, TargetDigest: target.TargetDigest})
	}
	sourceDirectory := conf.ExpandUser(c.authoritySource)
	authorityManifest, err := authority.LoadAuthorityMigrationManifest(sourceDirectory)
	if err != nil {
		return fmt.Errorf("authority manifest: %w", err)
	}
	if c.action == "sidecar" {
		receipt, err := authority.LoadAuthorityConversionReceipt(conf.ExpandUser(c.conversionReceipt))
		if err != nil {
			return fmt.Errorf("conversion receipt: %w", err)
		}
		seed, err := authority.LoadHashiCorpAuthoritySeedInventory(conf.ExpandUser(c.inventory), target)
		if err != nil {
			return fmt.Errorf("seed inventory: %w", err)
		}
		createdAt, err := time.Parse(time.RFC3339, seed.CreatedAt)
		if err != nil {
			return fmt.Errorf("seed inventory timestamp: %w", err)
		}
		sidecars := make(map[string]authority.HashiCorpFirstStartRestore, len(target.Members))
		sidecarPaths := make(map[string]string, len(target.Members))
		for _, member := range target.Members {
			directory, ok := destinations[member.NodeID]
			if !ok {
				return fmt.Errorf("destination-state-dirs: missing member %q", member.NodeID)
			}
			info, err := os.Lstat(directory)
			if err != nil {
				return fmt.Errorf("destination-state-dirs: inspect %s: %w", member.NodeID, err)
			}
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("destination-state-dirs: %s is not a regular directory", member.NodeID)
			}
			sidecar, err := authority.BuildHashiCorpFirstStartRestore(authorityManifest, target, receipt, seed, member.NodeID, createdAt)
			if err != nil {
				return fmt.Errorf("build first-start sidecar for %s: %w", member.NodeID, err)
			}
			sidecars[member.NodeID] = sidecar
			sidecarPaths[member.NodeID] = authority.HashiCorpFirstStartRestorePath(directory)
		}
		bundle, err := authority.BuildHashiCorpFirstStartRestoreBundle(authorityManifest, target, receipt, seed, sidecars, createdAt)
		if err != nil {
			return fmt.Errorf("build first-start restore bundle: %w", err)
		}
		// Complete every validation before publishing any member sidecar. This
		// keeps a missing member, malformed existing artifact, or bundle fork
		// from leaving a partially published first-start set behind.
		for _, member := range target.Members {
			if err := preflightHashiCorpFirstStartRestore(sidecarPaths[member.NodeID], sidecars[member.NodeID]); err != nil {
				return fmt.Errorf("preflight first-start sidecar for %s: %w", member.NodeID, err)
			}
		}
		if err := preflightHashiCorpFirstStartRestoreBundle(conf.ExpandUser(c.bundle), bundle); err != nil {
			return fmt.Errorf("preflight first-start restore bundle: %w", err)
		}
		for _, member := range target.Members {
			if err := authority.PublishHashiCorpFirstStartRestore(sidecarPaths[member.NodeID], sidecars[member.NodeID]); err != nil {
				return fmt.Errorf("publish first-start sidecar for %s: %w", member.NodeID, err)
			}
		}
		if err := authority.PublishHashiCorpFirstStartRestoreBundle(conf.ExpandUser(c.bundle), bundle); err != nil {
			return fmt.Errorf("publish first-start restore bundle: %w", err)
		}
		return json.NewEncoder(output).Encode(struct {
			Action       string `json:"action"`
			Members      int    `json:"members"`
			MigrationID  string `json:"migration_id"`
			TargetDigest string `json:"target_digest"`
		}{Action: c.action, Members: len(target.Members), MigrationID: target.MigrationID, TargetDigest: target.TargetDigest})
	}
	inventory, err := authority.PrepareHashiCorpAuthoritySeed(authority.HashiCorpAuthoritySeedSpec{
		Authority: authorityManifest, Target: target, SourceDirectory: sourceDirectory,
		SourceFenceID: c.sourceFenceID, SourceMembershipPath: conf.ExpandUser(c.sourceMembership), SourceCapturePath: conf.ExpandUser(c.sourceCapture), ConversionReceiptPath: conf.ExpandUser(c.conversionReceipt),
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

func preflightHashiCorpFirstStartRestore(path string, want authority.HashiCorpFirstStartRestore) error {
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return preflightHashiCorpFirstStartPublishDestination(path)
	} else if err != nil {
		return err
	}
	got, err := authority.LoadHashiCorpFirstStartRestore(path)
	if err != nil {
		return err
	}
	wantRaw, err := authority.MarshalHashiCorpFirstStartRestore(want)
	if err != nil {
		return err
	}
	gotRaw, err := authority.MarshalHashiCorpFirstStartRestore(got)
	if err != nil {
		return err
	}
	if !bytes.Equal(gotRaw, wantRaw) {
		return authority.ErrMigrationFork
	}
	return nil
}

func preflightHashiCorpFirstStartRestoreBundle(path string, want authority.HashiCorpFirstStartRestoreBundle) error {
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return preflightHashiCorpFirstStartPublishDestination(path)
	} else if err != nil {
		return err
	}
	got, err := authority.LoadHashiCorpFirstStartRestoreBundle(path)
	if err != nil {
		return err
	}
	wantRaw, err := authority.MarshalHashiCorpFirstStartRestoreBundle(want)
	if err != nil {
		return err
	}
	gotRaw, err := authority.MarshalHashiCorpFirstStartRestoreBundle(got)
	if err != nil {
		return err
	}
	if !bytes.Equal(gotRaw, wantRaw) {
		return authority.ErrMigrationFork
	}
	return nil
}

// preflightHashiCorpFirstStartPublishDestination checks the common failure
// that would otherwise be discovered only after earlier member sidecars had
// already been published. It probes the final file's existing parent without
// replacing or deleting any final artifact; a missing parent remains valid
// because the publisher creates it as part of its normal operation.
func preflightHashiCorpFirstStartPublishDestination(path string) error {
	absPath, err := filepath.Abs(path)
	if err != nil || absPath == "." || absPath == string(filepath.Separator) {
		return fmt.Errorf("%w: invalid first-start publish path", authority.ErrMigrationMismatch)
	}
	for current := absPath; ; current = filepath.Dir(current) {
		info, inspectErr := os.Lstat(current)
		if inspectErr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: first-start publish path contains symlink %s", authority.ErrMigrationMismatch, current)
			}
		} else if !errors.Is(inspectErr, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect first-start publish path: %v", authority.ErrMigrationMismatch, inspectErr)
		}
		parent := filepath.Dir(current)
		if parent == current {
			break
		}
	}
	parent := filepath.Dir(absPath)
	info, err := os.Lstat(parent)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: inspect first-start publish parent: %v", authority.ErrMigrationMismatch, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: first-start publish parent is not a regular directory", authority.ErrMigrationMismatch)
	}
	tmp, err := os.CreateTemp(parent, ".compactfs-first-start-preflight-*")
	if err != nil {
		return fmt.Errorf("%w: first-start publish parent is not writable: %v", authority.ErrMigrationMismatch, err)
	}
	tmpName := tmp.Name()
	if closeErr := tmp.Close(); closeErr != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("%w: close first-start publish probe: %v", authority.ErrMigrationMismatch, closeErr)
	}
	if removeErr := os.Remove(tmpName); removeErr != nil {
		return fmt.Errorf("%w: remove first-start publish probe: %v", authority.ErrMigrationMismatch, removeErr)
	}
	return nil
}
