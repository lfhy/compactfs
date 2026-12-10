package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"

	lfhflag "github.com/lfhy/flag"
)

// membershipApproveCommand records one principal's half of a two-principal
// membership approval. It never mutates Raft. The second distinct principal
// receives a token that is bound to the exact action/plan/target/evidence and
// consumed by the corresponding mutation on this same Meta process.
type membershipApproveCommand struct {
	config, server, action, planDigest, target, evidence string
	timeout                                              time.Duration
}

func (c *membershipApproveCommand) Init(args ...string) error {
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server membership-approve", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "membership_approve", "credentials", "", "admin role JSON")
	f.StringConfigVar(&c.server, "server", "membership_approve", "server", "", "exact Meta control URL")
	f.StringConfigVar(&c.action, "action", "membership_approve", "action", "", "plan|certificate|add|remove|transfer")
	f.StringConfigVar(&c.planDigest, "plan-digest", "membership_approve", "plan_digest", "", "lowercase SHA-256 plan digest")
	f.StringConfigVar(&c.target, "target", "membership_approve", "target", "", "id@address for add, member id for remove/transfer")
	f.StringConfigVar(&c.evidence, "evidence", "membership_approve", "evidence", "", "certificate leaf SHA-256 for certificate")
	f.DurationConfigVar(&c.timeout, "timeout", "membership_approve", "timeout", 2*time.Minute, "whole RPC deadline")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server membership-approve does not accept positional arguments")
	}
	if c.config == "" || c.server == "" || c.action == "" {
		return errors.New("server membership-approve requires --cluster-config, --server and --action")
	}
	if c.timeout <= 0 {
		return errors.New("server membership-approve requires a positive timeout")
	}
	if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
		return err
	}
	if _, err := normalizeMetaApprovalBinding(c.action, c.planDigest, c.target, c.evidence); err != nil {
		return err
	}
	return nil
}

func (c *membershipApproveCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *membershipApproveCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("membership approval requires admin credentials")
	}
	endpoint, err := clusterruntime.ControlEndpoint(c.server)
	if err != nil {
		return err
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
	if err != nil {
		return fmt.Errorf("dial Meta control: %w", err)
	}
	defer rpc.Close()
	request := metaAuthorityApprovalRequest{
		Action: c.action, PlanDigest: c.planDigest, Target: c.target, EvidenceDigest: c.evidence,
	}
	var result metaAuthorityApprovalResult
	if err := rpc.Call(ctx, "authority.membership.approve", request, &result); err != nil {
		return err
	}
	encoder := json.NewEncoder(output)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}
