package server

// migration-authority-conversion is the operator entry point for the offline,
// post-stop weighted-to-HashiCorp conversion boundary. It publishes the
// CPFSAIM1 image artifact and the canonical conversion receipt only; it never
// starts Raft, opens a native database, or authorizes serving.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"

	lfhflag "github.com/lfhy/flag"
)

type migrationAuthorityConversionCommand struct {
	action string

	authoritySource  string
	sourceCapture    string
	sourceMembership string
	nativeManifest   string
	targetManifest   string
	imageDirectory   string
	receipt          string
	createdAt        string
}

func (c *migrationAuthorityConversionCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "plan" && args[0] != "inspect") {
		return errors.New("server migration-authority-conversion requires plan or inspect")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-authority-conversion "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_authority_conversion"
	f.StringConfigVar(&c.authoritySource, "authority-source", group, "authority_source", "", "已停止且带 migration fence 的 source Authority 目录")
	f.StringConfigVar(&c.sourceCapture, "source-capture", group, "source_capture", "", "canonical weighted source capture JSON")
	f.StringConfigVar(&c.sourceMembership, "source-membership", group, "source_membership", "", "canonical weighted source membership evidence JSON")
	f.StringConfigVar(&c.nativeManifest, "native-manifest", group, "native_manifest", "", "prepared canonical native migration manifest JSON")
	f.StringConfigVar(&c.targetManifest, "target-manifest", group, "target_manifest", "", "canonical HashiCorp target manifest JSON")
	f.StringConfigVar(&c.imageDirectory, "image-directory", group, "image_directory", "", "已存在、用于发布 CPFSAIM1 image artifact 的目录")
	f.StringConfigVar(&c.receipt, "receipt", group, "receipt", "", "要发布的 canonical conversion receipt 路径")
	f.StringConfigVar(&c.createdAt, "created-at", group, "created_at", "", "operator-owned UTC RFC3339 时间；默认当前整秒，精确重试须复用原值")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server migration-authority-conversion does not accept positional arguments")
	}
	for name, value := range map[string]string{
		"authority-source": c.authoritySource, "source-capture": c.sourceCapture,
		"source-membership": c.sourceMembership, "native-manifest": c.nativeManifest,
		"target-manifest": c.targetManifest, "image-directory": c.imageDirectory,
		"receipt": c.receipt,
	} {
		if value == "" {
			return fmt.Errorf("migration-authority-conversion plan requires --%s", name)
		}
	}
	if c.createdAt != "" {
		created, err := time.Parse(time.RFC3339, c.createdAt)
		if err != nil || created.UTC().Format(time.RFC3339) != c.createdAt {
			return errors.New("migration-authority-conversion --created-at must be canonical UTC RFC3339")
		}
	}
	if c.action == "inspect" && c.createdAt != "" {
		return errors.New("migration-authority-conversion inspect does not accept --created-at")
	}
	return nil
}

func (c *migrationAuthorityConversionCommand) Run(...string) error {
	return c.run(time.Now().UTC().Truncate(time.Second), io.Discard)
}

func (c *migrationAuthorityConversionCommand) run(now time.Time, output io.Writer) error {
	spec := clusterruntime.AuthorityConversionSpec{
		AuthoritySource:  conf.ExpandUser(c.authoritySource),
		SourceCapture:    conf.ExpandUser(c.sourceCapture),
		SourceMembership: conf.ExpandUser(c.sourceMembership),
		NativeManifest:   conf.ExpandUser(c.nativeManifest),
		TargetManifest:   conf.ExpandUser(c.targetManifest),
		ImageDirectory:   conf.ExpandUser(c.imageDirectory),
		Receipt:          conf.ExpandUser(c.receipt),
	}
	var result clusterruntime.AuthorityConversionResult
	var err error
	if c.action == "inspect" {
		result, err = clusterruntime.VerifyHashiCorpAuthorityConversion(spec)
	} else {
		if c.createdAt != "" {
			created, parseErr := time.Parse(time.RFC3339, c.createdAt)
			if parseErr != nil {
				return parseErr
			}
			now = created
		}
		spec.Now = now
		result, err = clusterruntime.PlanHashiCorpAuthorityConversion(spec)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(struct {
		Action string `json:"action"`
		clusterruntime.AuthorityConversionResult
	}{Action: c.action, AuthorityConversionResult: result})
}
