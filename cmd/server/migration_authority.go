package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// migrationAuthorityCommand exposes the low-level offline Authority directory
// staging boundary. It copies only authority.db plus migration evidence; it
// never creates or converts a consensus WAL, starts a node, or switches a
// service configuration. HashiCorp multi-member state must use the separate
// target-state/seed commands and rollout coordinator.
type migrationAuthorityCommand struct {
	action string

	source            string
	destination       string
	quarantine        string
	stagingQuarantine string
	engine            string
	version           uint64
}

func (c *migrationAuthorityCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "prepare" && args[0] != "rollback" && args[0] != "recover-staging") {
		return errors.New("server migration-authority requires prepare, rollback or recover-staging")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority"
	f.StringConfigVar(&c.source, "source", group, "source", "", "stopped source Authority directory")
	f.StringConfigVar(&c.destination, "destination", group, "destination", "", "fresh destination Authority directory")
	f.StringConfigVar(&c.quarantine, "quarantine", group, "quarantine", "", "rollback quarantine directory")
	f.StringConfigVar(&c.stagingQuarantine, "staging-quarantine", group, "staging_quarantine", "", "explicit archive path for an incomplete migration staging directory")
	f.StringConfigVar(&c.engine, "destination-engine", group, "destination_engine", "", "destination Authority engine")
	f.Uint64ConfigVar(&c.version, "destination-version", group, "destination_version", 0, "destination Authority engine version")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority does not accept positional arguments")
	}
	switch c.action {
	case "prepare", "recover-staging":
		if strings.TrimSpace(c.source) == "" || strings.TrimSpace(c.destination) == "" || strings.TrimSpace(c.engine) == "" || c.version == 0 {
			return fmt.Errorf("migration-authority %s requires source, destination, destination engine and destination version", c.action)
		}
		if strings.TrimSpace(c.quarantine) != "" {
			return fmt.Errorf("migration-authority %s does not accept rollback quarantine", c.action)
		}
		if c.action == "prepare" && strings.TrimSpace(c.stagingQuarantine) != "" {
			return errors.New("migration-authority prepare does not accept staging-quarantine")
		}
		if c.action == "recover-staging" && strings.TrimSpace(c.stagingQuarantine) == "" {
			return errors.New("migration-authority recover-staging requires staging-quarantine")
		}
	case "rollback":
		if strings.TrimSpace(c.destination) == "" || strings.TrimSpace(c.quarantine) == "" {
			return errors.New("migration-authority rollback requires destination and quarantine")
		}
		if strings.TrimSpace(c.source) != "" || strings.TrimSpace(c.engine) != "" || c.version != 0 || strings.TrimSpace(c.stagingQuarantine) != "" {
			return errors.New("migration-authority rollback accepts only destination and quarantine")
		}
	}
	if c.version > uint64(^uint32(0)) {
		return errors.New("migration-authority destination version exceeds uint32")
	}
	if c.version != 0 && c.version != uint64(authority.EngineVersionV1) {
		return fmt.Errorf("migration-authority supports only engine version %d", authority.EngineVersionV1)
	}
	return nil
}

func (c *migrationAuthorityCommand) Run(...string) error {
	return c.run(os.Stdout)
}

type migrationAuthorityResult struct {
	Action            string                               `json:"action"`
	Mode              string                               `json:"mode"`
	WALConverted      bool                                 `json:"wal_converted"`
	MigrationID       string                               `json:"migration_id"`
	ManifestSHA256    string                               `json:"manifest_sha256"`
	Manifest          authority.AuthorityMigrationManifest `json:"manifest"`
	Source            string                               `json:"source,omitempty"`
	Destination       string                               `json:"destination"`
	Quarantine        string                               `json:"quarantine,omitempty"`
	Quarantined       bool                                 `json:"quarantined,omitempty"`
	StagingQuarantine string                               `json:"staging_quarantine,omitempty"`
	StagingRecovered  bool                                 `json:"staging_recovered,omitempty"`
}

func (c *migrationAuthorityCommand) run(output io.Writer) error {
	result := migrationAuthorityResult{
		Action:       c.action,
		Mode:         "authority-directory-staging",
		WALConverted: false,
	}
	switch c.action {
	case "prepare":
		engine := authority.EngineID(strings.TrimSpace(c.engine))
		manifest, err := authority.ExecuteAuthorityMigration(
			conf.ExpandUser(c.source), conf.ExpandUser(c.destination), engine)
		if err != nil {
			return err
		}
		// Re-read both sides after the executor returns. This keeps the CLI's
		// JSON result bound to the exact no-replace destination that is on disk,
		// including an idempotent retry after a process crash.
		validated, err := authority.ValidatePreparedAuthorityMigration(
			conf.ExpandUser(c.source), conf.ExpandUser(c.destination), engine)
		if err != nil {
			return err
		}
		if !sameMigrationIdentityForCLI(manifest, validated) {
			return fmt.Errorf("authority migration manifest changed during validation")
		}
		result.Manifest = validated
		result.Source = conf.ExpandUser(c.source)
		result.Destination = conf.ExpandUser(c.destination)
	case "recover-staging":
		engine := authority.EngineID(strings.TrimSpace(c.engine))
		recovered, err := authority.QuarantineIncompleteAuthorityMigrationStaging(
			conf.ExpandUser(c.source), conf.ExpandUser(c.destination), engine, conf.ExpandUser(c.stagingQuarantine))
		if err != nil {
			return err
		}
		result.Manifest = recovered.Manifest
		result.Source = conf.ExpandUser(c.source)
		result.Destination = conf.ExpandUser(c.destination)
		result.StagingQuarantine = recovered.QuarantineDirectory
		result.StagingRecovered = true
	case "rollback":
		manifest, err := authority.RollbackAuthorityMigration(
			conf.ExpandUser(c.destination), conf.ExpandUser(c.quarantine))
		if err != nil {
			return err
		}
		validated, err := authority.ValidateQuarantinedAuthorityMigration(conf.ExpandUser(c.quarantine))
		if err != nil {
			return err
		}
		if !sameMigrationIdentityForCLI(manifest, validated) {
			return fmt.Errorf("quarantined migration manifest changed during validation")
		}
		result.Manifest = validated
		result.Destination = conf.ExpandUser(c.destination)
		result.Quarantine = conf.ExpandUser(c.quarantine)
		result.Quarantined = true
	default:
		return fmt.Errorf("unsupported migration-authority action %q", c.action)
	}
	digest, err := migrationManifestSHA256ForCLI(result.Manifest)
	if err != nil {
		return err
	}
	result.MigrationID = result.Manifest.MigrationID
	result.ManifestSHA256 = digest
	return json.NewEncoder(output).Encode(result)
}

func migrationManifestSHA256ForCLI(manifest authority.AuthorityMigrationManifest) (string, error) {
	raw, err := json.Marshal(manifest)
	if err != nil {
		return "", fmt.Errorf("encode authority migration manifest: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func sameMigrationIdentityForCLI(left, right authority.AuthorityMigrationManifest) bool {
	left.CreatedAt, right.CreatedAt = "", ""
	return left == right
}
