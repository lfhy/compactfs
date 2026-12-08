package server

// migration-native is the operator CLI for the offline native-domain plan that
// the conversion receipt binds. It takes explicit stopped-source files and
// watermarks, locks each source, records size/mode/SHA-256, and publishes the
// canonical manifest. It never writes a destination database or starts Raft.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

type migrationNativeCommand struct {
	action string

	authoritySource    string
	destinationEngine  string
	destinationVersion uint64
	domains            string
	manifest           string
	createdAt          string
	capture            string
	domain             string
	output             string
}

func (c *migrationNativeCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "plan" && args[0] != "materialize") {
		return errors.New("server migration-native requires plan or materialize")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-native "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_native"
	f.StringConfigVar(&c.authoritySource, "authority-source", group, "authority_source", "", "已停止的 source Authority 目录（含 canonical migration manifest）")
	f.StringConfigVar(&c.destinationEngine, "destination-engine", group, "destination_engine", "", "目标 Authority 引擎，例如 hashicorp-raft")
	f.Uint64ConfigVar(&c.destinationVersion, "destination-version", group, "destination_version", 0, "目标 Authority 引擎版本；当前仅 1")
	f.StringConfigVar(&c.domains, "domains", group, "domains", "", "stopped native domain 输入 JSON")
	f.StringConfigVar(&c.manifest, "manifest", group, "manifest", "", "要发布的 canonical native migration manifest 路径")
	f.StringConfigVar(&c.createdAt, "created-at", group, "created_at", "", "operator-owned UTC RFC3339 时间；默认当前整秒，精确重试须复用原值")
	f.StringConfigVar(&c.capture, "capture", group, "capture", "", "authenticated source capture JSON containing the CPFSAIM1 image")
	f.StringConfigVar(&c.domain, "domain", group, "domain", "", "snapshot domain to materialize, for example writerlease")
	f.StringConfigVar(&c.output, "output", group, "output", "", "exact file path a later native plan will hash")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-native does not accept positional arguments")
	}
	if c.action == "materialize" {
		if c.capture == "" || c.domain == "" || c.output == "" {
			return errors.New("migration-native materialize requires --capture, --domain and --output")
		}
		return nil
	}
	for name, value := range map[string]string{
		"authority-source": c.authoritySource, "destination-engine": c.destinationEngine,
		"domains": c.domains, "manifest": c.manifest,
	} {
		if value == "" {
			return fmt.Errorf("migration-native plan requires --%s", name)
		}
	}
	if c.destinationVersion != uint64(clusterauthority.EngineVersionV1) {
		return fmt.Errorf("migration-native supports only destination version %d", clusterauthority.EngineVersionV1)
	}
	if c.createdAt != "" {
		created, err := time.Parse(time.RFC3339, c.createdAt)
		if err != nil || created.UTC().Format(time.RFC3339) != c.createdAt {
			return errors.New("migration-native --created-at must be canonical UTC RFC3339")
		}
	}
	return nil
}

func (c *migrationNativeCommand) Run(...string) error {
	if c.action == "materialize" {
		return c.runMaterialize(os.Stdout)
	}
	return c.run(time.Now().UTC().Truncate(time.Second), io.Discard)
}

func (c *migrationNativeCommand) runMaterialize(output io.Writer) error {
	err := clusterruntime.MaterializeMigrationSnapshotDomain(conf.ExpandUser(c.capture), c.domain, conf.ExpandUser(c.output))
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(struct {
		Action string `json:"action"`
		Domain string `json:"domain"`
		Output string `json:"output"`
	}{Action: c.action, Domain: c.domain, Output: conf.ExpandUser(c.output)})
}

func (c *migrationNativeCommand) run(now time.Time, output io.Writer) error {
	if c.createdAt != "" {
		created, err := time.Parse(time.RFC3339, c.createdAt)
		if err != nil {
			return err
		}
		now = created
	}
	specs, err := clusterruntime.LoadNativeMigrationDomainSpecs(conf.ExpandUser(c.domains))
	if err != nil {
		return err
	}
	manifest, err := clusterruntime.PlanNativeMigrationFromAuthority(
		conf.ExpandUser(c.manifest), conf.ExpandUser(c.authoritySource),
		clusterauthority.MigrationEngine{Engine: clusterauthority.EngineID(c.destinationEngine), Version: uint32(c.destinationVersion)},
		specs, now)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(raw)
	return json.NewEncoder(output).Encode(struct {
		Action         string                                 `json:"action"`
		MigrationID    string                                 `json:"migration_id"`
		Phase          string                                 `json:"phase"`
		CreatedAt      string                                 `json:"created_at"`
		SourceApplied  uint64                                 `json:"source_applied"`
		SourceHead     string                                 `json:"source_head_hash"`
		Domains        []clusterruntime.NativeMigrationDomain `json:"domains"`
		ManifestSHA256 string                                 `json:"manifest_sha256"`
	}{Action: c.action, MigrationID: manifest.MigrationID, Phase: manifest.Phase, CreatedAt: manifest.CreatedAt,
		SourceApplied: manifest.Source.Applied, SourceHead: manifest.Source.HeadHash,
		Domains: manifest.Domains, ManifestSHA256: hex.EncodeToString(sum[:])})
}
