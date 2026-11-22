package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// snapshotCommand creates one durable local applied checkpoint through the
// current Meta Raft leader. It is an operator control-plane action, not a
// client filesystem path and not a remote-snapshot install or WAL compaction.
type snapshotCommand struct {
	gatewayOptions conf.GatewayOptions
	config, server string
	timeout        time.Duration
}

func (c *snapshotCommand) Init(args ...string) error {
	if len(args) == 0 || args[0] != "create" {
		return errors.New("server snapshot requires the create action")
	}
	args = args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server snapshot create", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "snapshot", "credentials", "", "admin.json identity")
	f.StringConfigVar(&c.server, "server", "snapshot", "server", "", "Meta/Gateway URL; defaults to the identity meta_server")
	f.DurationConfigVar(&c.timeout, "timeout", "snapshot", "timeout", 2*time.Minute, "whole RPC deadline")
	originalGateway := c.gatewayOptions
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", clusterruntime.GatewayDefault(originalGateway), "gateway base URL")
	if err := f.Parse(args); err != nil {
		return err
	}
	if originalGateway.FromCLI {
		c.gatewayOptions.Gateway = originalGateway.Gateway
	}
	if c.server == "" && (originalGateway.Explicit || f.GetConfig().IsSet("cluster.gw")) {
		c.server, err = clusterruntime.GatewayURL(c.gatewayOptions.Gateway)
		if err != nil {
			return err
		}
	}
	if len(f.Args()) != 0 {
		return errors.New("server snapshot create does not accept positional arguments")
	}
	if c.config == "" || c.timeout <= 0 {
		return errors.New("server snapshot create requires an admin cluster config and positive timeout")
	}
	if c.server != "" {
		if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
			return err
		}
	}
	return nil
}

func (c *snapshotCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *snapshotCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("applied snapshot creation requires admin credentials")
	}
	endpoint := c.server
	if endpoint == "" {
		endpoint = cfg.MetaServer
	}
	endpoint, err = clusterruntime.ControlEndpoint(endpoint)
	if err != nil {
		return err
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
	if err != nil {
		return err
	}
	defer rpc.Close()
	var result authority.SnapshotCreateResult
	if err := rpc.Call(ctx, authority.MethodSnapshotCreate, authority.SnapshotCreateRequest{}, &result); err != nil {
		return err
	}
	if result.Generation == 0 || result.LastIncludedIndex == 0 || result.LastIncludedTerm == 0 ||
		result.Commit < result.LastIncludedIndex || result.Applied < result.LastIncludedIndex ||
		result.Bytes <= 0 || len(result.SHA256) != 64 {
		return errors.New("Meta returned an invalid applied snapshot description")
	}
	return json.NewEncoder(output).Encode(result)
}
