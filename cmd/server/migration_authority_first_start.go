package server

import (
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

// migrationAuthorityFirstStartCommand is the operator-facing offline
// pre-start boundary for a materialized HashiCorp target. It validates and
// checkpoints existing root/seed/restore artifacts; it never starts Raft or
// grants serving authorization.
type migrationAuthorityFirstStartCommand struct {
	action               string
	source               string
	targetManifest       string
	receipt              string
	sourceCapture        string
	sourceMembership     string
	seedInventory        string
	restoreBundle        string
	authorityDirectories string
	stateDirectories     string
	authorityQuarantines string
	seedQuarantine       string
	plan                 string
	checkpoint           string
	materialization      string
}

func (c *migrationAuthorityFirstStartCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "prepare" && args[0] != "inspect" && args[0] != "rollback") {
		return errors.New("server migration-authority-first-start requires prepare, inspect or rollback")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-first-start "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority_first_start"
	f.StringConfigVar(&c.source, "source", group, "source", "", "stopped source Authority directory")
	f.StringConfigVar(&c.targetManifest, "target-manifest", group, "target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.receipt, "receipt", group, "receipt", "", "conversion receipt JSON")
	f.StringConfigVar(&c.sourceCapture, "source-capture", group, "source_capture", "", "optional authenticated weighted source capture JSON")
	f.StringConfigVar(&c.sourceMembership, "source-membership", group, "source_membership", "", "weighted source membership evidence JSON")
	f.StringConfigVar(&c.seedInventory, "seed-inventory", group, "seed_inventory", "", "initializing HashiCorp seed inventory JSON")
	f.StringConfigVar(&c.restoreBundle, "restore-bundle", group, "restore_bundle", "", "first-start restore bundle JSON")
	f.StringConfigVar(&c.authorityDirectories, "authority-dirs", group, "authority_dirs", "", "canonical JSON map of member IDs to Authority roots")
	f.StringConfigVar(&c.stateDirectories, "state-dirs", group, "state_dirs", "", "canonical JSON map of member IDs to HashiCorp state directories")
	f.StringConfigVar(&c.authorityQuarantines, "authority-quarantines", group, "authority_quarantines", "", "canonical JSON map of member IDs to Authority quarantine roots")
	f.StringConfigVar(&c.seedQuarantine, "seed-quarantine", group, "seed_quarantine", "", "seed state quarantine root")
	f.StringConfigVar(&c.plan, "plan", group, "plan", "", "immutable pre-start plan JSON")
	f.StringConfigVar(&c.checkpoint, "checkpoint", group, "checkpoint", "", "immutable prepared checkpoint JSON")
	f.StringConfigVar(&c.materialization, "materialization-checkpoint", group, "materialization_checkpoint", "", "optional versioned offline materialization checkpoint JSON")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-first-start does not accept positional arguments")
	}
	for name, value := range map[string]string{
		"source": c.source, "target-manifest": c.targetManifest, "receipt": c.receipt,
		"seed-inventory": c.seedInventory, "restore-bundle": c.restoreBundle,
		"authority-dirs": c.authorityDirectories, "state-dirs": c.stateDirectories,
		"authority-quarantines": c.authorityQuarantines, "seed-quarantine": c.seedQuarantine,
		"plan": c.plan, "checkpoint": c.checkpoint,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("migration-authority-first-start %s requires --%s", c.action, name)
		}
	}
	if c.action == "rollback" && strings.TrimSpace(c.materialization) != "" {
		return errors.New("migration-authority-first-start rollback does not accept --materialization-checkpoint")
	}
	return nil
}

func (c *migrationAuthorityFirstStartCommand) Run(...string) error {
	return c.run(os.Stdout)
}

type migrationAuthorityFirstStartResult struct {
	Action          string                                        `json:"action"`
	Mode            string                                        `json:"mode"`
	Plan            *authority.HashiCorpPreStartPlan              `json:"plan,omitempty"`
	Checkpoint      *authority.HashiCorpPreStartCheckpoint        `json:"checkpoint,omitempty"`
	Materialization *authority.HashiCorpMaterializationCheckpoint `json:"materialization,omitempty"`
	RolledBack      bool                                          `json:"rolled_back,omitempty"`
}

func (c *migrationAuthorityFirstStartCommand) spec() (authority.HashiCorpPreStartExecutorSpec, error) {
	source := conf.ExpandUser(c.source)
	authorityManifest, err := authority.ValidateAuthorityMigrationSource(source, authority.EngineHashiCorpRaft)
	if err != nil {
		return authority.HashiCorpPreStartExecutorSpec{}, err
	}
	target, err := authority.LoadHashiCorpTargetManifest(conf.ExpandUser(c.targetManifest))
	if err != nil {
		return authority.HashiCorpPreStartExecutorSpec{}, err
	}
	loadMap := func(path, label string) (map[string]string, error) {
		m, err := loadAuthorityRootSetMap(conf.ExpandUser(path))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", label, err)
		}
		return m, nil
	}
	authorityDirectories, err := loadMap(c.authorityDirectories, "authority-dirs")
	if err != nil {
		return authority.HashiCorpPreStartExecutorSpec{}, err
	}
	stateDirectories, err := loadMap(c.stateDirectories, "state-dirs")
	if err != nil {
		return authority.HashiCorpPreStartExecutorSpec{}, err
	}
	authorityQuarantines, err := loadMap(c.authorityQuarantines, "authority-quarantines")
	if err != nil {
		return authority.HashiCorpPreStartExecutorSpec{}, err
	}
	return authority.HashiCorpPreStartExecutorSpec{
		SourceDirectory: source, Authority: authorityManifest, Target: target,
		ReceiptPath: conf.ExpandUser(c.receipt), SourceMembershipPath: optionalExpanded(c.sourceMembership),
		SourceCapturePath: optionalExpanded(c.sourceCapture),
		SeedInventoryPath: conf.ExpandUser(c.seedInventory), RestoreBundlePath: conf.ExpandUser(c.restoreBundle),
		AuthorityDirectories: authorityDirectories, StateDirectories: stateDirectories, AuthorityQuarantines: authorityQuarantines,
		SeedQuarantineRoot: conf.ExpandUser(c.seedQuarantine), PlanPath: conf.ExpandUser(c.plan), CheckpointPath: conf.ExpandUser(c.checkpoint),
	}, nil
}

func optionalExpanded(path string) string {
	if strings.TrimSpace(path) == "" {
		return ""
	}
	return conf.ExpandUser(path)
}

func (c *migrationAuthorityFirstStartCommand) run(output io.Writer) error {
	spec, err := c.spec()
	if err != nil {
		return err
	}
	result := migrationAuthorityFirstStartResult{Action: c.action, Mode: "hashicorp-pre-start-package"}
	switch c.action {
	case "prepare":
		var checkpoint authority.HashiCorpPreStartCheckpoint
		if strings.TrimSpace(c.materialization) != "" {
			materialization, materializationErr := authority.PrepareHashiCorpMaterialization(authority.HashiCorpMaterializationSpec{PreStart: spec, CheckpointPath: conf.ExpandUser(c.materialization)})
			if materializationErr != nil {
				return materializationErr
			}
			result.Materialization = &materialization
			checkpoint, err = authority.LoadHashiCorpPreStartCheckpoint(spec.CheckpointPath)
			if err != nil {
				return err
			}
		} else {
			checkpoint, err = authority.CheckpointHashiCorpPreStartPlan(spec)
			if err != nil {
				return err
			}
		}
		plan, err := authority.LoadHashiCorpPreStartPlan(spec.PlanPath)
		if err != nil {
			return err
		}
		result.Plan, result.Checkpoint = &plan, &checkpoint
	case "inspect":
		var plan authority.HashiCorpPreStartPlan
		if strings.TrimSpace(c.materialization) != "" {
			materialization, materializationErr := authority.InspectHashiCorpMaterialization(authority.HashiCorpMaterializationSpec{PreStart: spec, CheckpointPath: conf.ExpandUser(c.materialization)})
			if materializationErr != nil {
				return materializationErr
			}
			result.Materialization = &materialization
			plan, err = authority.LoadHashiCorpPreStartPlan(spec.PlanPath)
			if err != nil {
				return err
			}
		} else {
			plan, err = authority.InspectHashiCorpPreStartPlan(spec)
			if err != nil {
				return err
			}
		}
		result.Plan = &plan
	case "rollback":
		if err := authority.RollbackHashiCorpPreStartPlan(spec); err != nil {
			return err
		}
		result.RolledBack = true
	}
	return json.NewEncoder(output).Encode(result)
}
