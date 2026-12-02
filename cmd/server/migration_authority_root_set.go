package server

import (
	"bytes"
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

// migrationAuthorityRootSetCommand is the operator-facing wrapper for fresh
// HashiCorp Authority roots. It publishes only manifest evidence and never
// creates a consensus WAL, starts a member, converts weighted history, or
// claims a cross-directory transaction.
type migrationAuthorityRootSetCommand struct {
	action                 string
	source                 string
	targetManifest         string
	destinationDirectories string
	quarantine             string
	quarantineDirectories  string
}

func (c *migrationAuthorityRootSetCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "prepare" && args[0] != "rollback") {
		return errors.New("server migration-authority-root-set requires prepare or rollback")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-root-set "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority_root_set"
	f.StringConfigVar(&c.source, "source", group, "source", "", "stopped source Authority directory")
	f.StringConfigVar(&c.targetManifest, "target-manifest", group, "target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.destinationDirectories, "destination-dirs", group, "destination_dirs", "", "canonical JSON map of target member IDs to fresh Authority roots")
	f.StringConfigVar(&c.quarantine, "quarantine", group, "quarantine", "", "common staging quarantine root used by prepare")
	f.StringConfigVar(&c.quarantineDirectories, "quarantine-dirs", group, "quarantine_dirs", "", "canonical JSON map of target member IDs to rollback quarantine roots")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-root-set does not accept positional arguments")
	}
	if strings.TrimSpace(c.source) == "" || strings.TrimSpace(c.targetManifest) == "" || strings.TrimSpace(c.destinationDirectories) == "" {
		return errors.New("migration-authority-root-set requires source, target manifest and destination map")
	}
	if c.action == "prepare" {
		if strings.TrimSpace(c.quarantine) == "" {
			return errors.New("migration-authority-root-set prepare requires quarantine")
		}
		if strings.TrimSpace(c.quarantineDirectories) != "" {
			return errors.New("migration-authority-root-set prepare does not accept quarantine-dirs")
		}
	} else {
		if strings.TrimSpace(c.quarantineDirectories) == "" {
			return errors.New("migration-authority-root-set rollback requires quarantine-dirs")
		}
		if strings.TrimSpace(c.quarantine) != "" {
			return errors.New("migration-authority-root-set rollback does not accept quarantine")
		}
	}
	return nil
}

func (c *migrationAuthorityRootSetCommand) Run(...string) error {
	return c.run(os.Stdout)
}

type migrationAuthorityRootSetResult struct {
	Action         string                               `json:"action"`
	Mode           string                               `json:"mode"`
	WALConverted   bool                                 `json:"wal_converted"`
	MigrationID    string                               `json:"migration_id"`
	ManifestSHA256 string                               `json:"manifest_sha256"`
	Manifest       authority.AuthorityMigrationManifest `json:"manifest"`
	TargetID       string                               `json:"target_id"`
	TargetDigest   string                               `json:"target_digest"`
	Source         string                               `json:"source"`
	Destinations   map[string]string                    `json:"destinations"`
	Quarantine     string                               `json:"quarantine,omitempty"`
	Quarantines    map[string]string                    `json:"quarantines,omitempty"`
	Quarantined    bool                                 `json:"quarantined,omitempty"`
}

func (c *migrationAuthorityRootSetCommand) run(output io.Writer) error {
	source := conf.ExpandUser(c.source)
	target, err := authority.LoadHashiCorpTargetManifest(conf.ExpandUser(c.targetManifest))
	if err != nil {
		return err
	}
	destinations, err := loadAuthorityRootSetMap(conf.ExpandUser(c.destinationDirectories))
	if err != nil {
		return fmt.Errorf("destination-dirs: %w", err)
	}
	var manifest authority.AuthorityMigrationManifest
	result := migrationAuthorityRootSetResult{
		Action:       c.action,
		Mode:         "hashicorp-authority-root-set",
		WALConverted: false,
		Source:       source,
		Destinations: destinations,
		TargetID:     target.MigrationID,
		TargetDigest: target.TargetDigest,
	}
	if c.action == "prepare" {
		manifest, err = authority.ValidateAuthorityMigrationSource(source, authority.EngineHashiCorpRaft)
		if err != nil {
			return err
		}
		quarantine := conf.ExpandUser(c.quarantine)
		if err := authority.PrepareHashiCorpAuthorityRootSet(source, target, destinations, quarantine); err != nil {
			return err
		}
		if err := authority.ValidateHashiCorpAuthorityRootSet(target, manifest, destinations); err != nil {
			return err
		}
		result.Quarantine = quarantine
	} else {
		quarantines, mapErr := loadAuthorityRootSetMap(conf.ExpandUser(c.quarantineDirectories))
		if mapErr != nil {
			return fmt.Errorf("quarantine-dirs: %w", mapErr)
		}
		var manifestErr error
		manifest, manifestErr = loadAuthorityRootSetManifest(target, destinations, quarantines)
		if manifestErr != nil {
			return manifestErr
		}
		if err := authority.RollbackHashiCorpAuthorityRootSetToQuarantines(source, target, manifest, destinations, quarantines); err != nil {
			return err
		}
		result.Quarantines = quarantines
		result.Quarantined = true
	}
	result.Manifest = manifest
	result.MigrationID = manifest.MigrationID
	result.ManifestSHA256, err = migrationManifestSHA256ForCLI(manifest)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}

func loadAuthorityRootSetManifest(target authority.HashiCorpTargetManifest, destinations, quarantines map[string]string) (authority.AuthorityMigrationManifest, error) {
	var manifest authority.AuthorityMigrationManifest
	found := false
	for _, member := range target.Members {
		for _, path := range []string{destinations[member.NodeID], quarantines[member.NodeID]} {
			if strings.TrimSpace(path) == "" {
				continue
			}
			loaded, err := authority.LoadAuthorityMigrationManifest(path)
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, authority.ErrMigrationRequired) {
				continue
			}
			if err != nil {
				return authority.AuthorityMigrationManifest{}, err
			}
			if !found {
				manifest, found = loaded, true
			} else if manifest != loaded {
				return authority.AuthorityMigrationManifest{}, fmt.Errorf("%w: Authority root manifests differ", authority.ErrMigrationMismatch)
			}
		}
	}
	if !found {
		return authority.AuthorityMigrationManifest{}, fmt.Errorf("%w: Authority root set has no migration manifest", authority.ErrMigrationRequired)
	}
	if err := authority.ValidateHashiCorpTargetManifestForAuthority(target, manifest); err != nil {
		return authority.AuthorityMigrationManifest{}, err
	}
	return manifest, nil
}

func loadAuthorityRootSetMap(path string) (map[string]string, error) {
	if err := rejectServerPathSymlinks(path); err != nil {
		return nil, err
	}
	raw, err := readServerBoundedRegularFile(path, 64<<10, "Authority root map must be a bounded regular file")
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
		return nil, errors.New("Authority root map has trailing data")
	}
	if len(directories) == 0 {
		return nil, errors.New("Authority root map is empty")
	}
	for nodeID, directory := range directories {
		if strings.TrimSpace(nodeID) == "" || strings.TrimSpace(directory) == "" {
			return nil, errors.New("Authority root map contains an empty member or path")
		}
	}
	canonical, err := json.Marshal(directories)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(raw, canonical) {
		return nil, errors.New("Authority root map is not canonical JSON")
	}
	return directories, nil
}
