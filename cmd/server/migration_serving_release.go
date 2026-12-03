package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	lfhflag "github.com/lfhy/flag"
)

// This local operator command consumes only a proof set already verified by
// its caller. It does not verify proof contents, collect new runtime evidence,
// or move the rollout coordinator into serving. Prepare persists intent only;
// resume publishes exactly the grants bound to that fixed intent.
type migrationServingReleaseCommand struct {
	action, planFile, destinationDirs                     string
	service, completionDirectory, proofFile, authorizedAt string
	timeout                                               time.Duration
}

func (c *migrationServingReleaseCommand) Init(args ...string) error {
	if len(args) == 0 || (args[0] != "prepare" && args[0] != "resume") {
		return errors.New("server migration-serving-release requires prepare or resume")
	}
	c.action, args = args[0], args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server migration-serving-release "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	group := "cluster.migration_serving_release"
	f.StringConfigVar(&c.planFile, "plan-file", group, "plan_file", "", "immutable release plan outside all target Authority roots")
	f.StringConfigVar(&c.destinationDirs, "destination-dirs", group, "destination_dirs", "", "canonical JSON map of every target member to its Authority root")
	f.DurationConfigVar(&c.timeout, "timeout", group, "timeout", 2*time.Minute, "whole local operation deadline")
	if c.action == "prepare" {
		f.StringConfigVar(&c.service, "service", group, "service", "", "Authority service: meta or auth")
		f.StringConfigVar(&c.completionDirectory, "completion-directory", group, "completion_directory", "", "target member root containing the original activation completion")
		f.StringConfigVar(&c.proofFile, "proof-file", group, "proof_file", "", "fixed whole-target proof already verified by the trusted operator; contents are not validated here")
		f.StringConfigVar(&c.authorizedAt, "authorized-at", group, "authorized_at", "", "fixed authorization timestamp in canonical UTC RFC3339")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("migration-serving-release does not accept positional arguments")
	}
	if strings.TrimSpace(c.planFile) == "" || strings.TrimSpace(c.destinationDirs) == "" || c.timeout <= 0 {
		return errors.New("migration-serving-release requires plan-file, destination-dirs and a positive timeout")
	}
	if c.action == "prepare" {
		stamp, err := time.Parse(time.RFC3339, c.authorizedAt)
		if (c.service != "meta" && c.service != "auth") || strings.TrimSpace(c.completionDirectory) == "" || strings.TrimSpace(c.proofFile) == "" || err != nil || stamp.UTC().Format(time.RFC3339) != c.authorizedAt {
			return errors.New("prepare requires meta|auth service, completion-directory, verified proof-file and a fixed canonical UTC authorized-at")
		}
	}
	return nil
}

func (c *migrationServingReleaseCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *migrationServingReleaseCommand) run(ctx context.Context, output io.Writer) error {
	if ctx == nil {
		return errors.New("serving release context required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	directories, err := loadAuthorityRootSetMap(conf.ExpandUser(c.destinationDirs))
	if err != nil {
		return err
	}
	planPath := conf.ExpandUser(c.planFile)
	if c.action == "prepare" {
		proofPath := conf.ExpandUser(c.proofFile)
		if err := rejectServerPathSymlinks(proofPath); err != nil {
			return err
		}
		proof, err := readServerBoundedRegularFile(proofPath, 32<<20, "serving transition proof must be a bounded regular non-symlink file")
		if err != nil {
			return err
		}
		stamp, err := time.Parse(time.RFC3339, c.authorizedAt)
		if err != nil {
			return err
		}
		plan, err := authority.PrepareHashiCorpFirstStartServingReleaseForVerifiedTransition(ctx, planPath, directories, c.service, conf.ExpandUser(c.completionDirectory), proof, stamp)
		if err != nil {
			return err
		}
		return writeMigrationServingReleaseResult(output, struct {
			Action     string `json:"action"`
			PlanSHA256 string `json:"plan_sha256"`
			Members    int    `json:"members"`
		}{c.action, plan.SHA256, len(plan.Members)})
	}
	if c.action != "resume" {
		return errors.New("unknown serving release action")
	}
	result, err := authority.ResumeHashiCorpFirstStartServingRelease(ctx, planPath, directories)
	if err != nil {
		return err
	}
	return writeMigrationServingReleaseResult(output, struct {
		Action     string `json:"action"`
		PlanSHA256 string `json:"plan_sha256"`
		Members    int    `json:"members"`
		Complete   bool   `json:"complete"`
	}{c.action, result.PlanSHA256, int(result.Members), result.Complete})
}

// Output errors cannot undo a persisted plan or a published authorization.
// Keep those durable artifacts and report a short response as an I/O error.
func writeMigrationServingReleaseResult(output io.Writer, result any) error {
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	n, err := output.Write(raw)
	if err != nil {
		return err
	}
	if n != len(raw) {
		return io.ErrShortWrite
	}
	return nil
}
