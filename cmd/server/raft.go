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

// raftCommand exposes the opt-in Authority WAL compaction gate through the
// authenticated admin control plane. It never creates a snapshot and has no
// caller-selectable generation, index or retained boundary.
type raftCommand struct {
	gatewayOptions conf.GatewayOptions
	config, server string
	timeout        time.Duration
}

func (c *raftCommand) Init(args ...string) error {
	if len(args) == 0 || args[0] != "compact-wal" {
		return errors.New("server raft requires the compact-wal action")
	}
	args = args[1:]
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server raft compact-wal", lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "raft", "credentials", "", "admin.json identity")
	f.StringConfigVar(&c.server, "server", "raft", "server", "", "Meta/Gateway URL; defaults to the identity meta_server")
	f.DurationConfigVar(&c.timeout, "timeout", "raft", "timeout", 2*time.Minute, "whole RPC deadline")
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
		return errors.New("server raft compact-wal does not accept positional arguments")
	}
	if c.config == "" || c.timeout <= 0 {
		return errors.New("server raft compact-wal requires an admin cluster config and positive timeout")
	}
	if c.server != "" {
		if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
			return err
		}
	}
	return nil
}

func (c *raftCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *raftCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("Raft WAL compaction requires admin credentials")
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
	var result authority.RaftWALCompaction
	if err := rpc.Call(ctx, authority.MethodRaftWALCompaction, authority.RaftWALCompactionRequest{}, &result); err != nil {
		return err
	}
	if err := validateRaftWALCompactionResult(result); err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(result)
}

func validateRaftWALCompactionResult(result authority.RaftWALCompaction) error {
	if result.LeaderTerm == 0 || result.SnapshotGeneration == 0 ||
		result.CompactedThrough == 0 || result.CompactedThrough == ^uint64(0) ||
		result.CompactedTerm == 0 || result.RetainedFirst != result.CompactedThrough+1 ||
		result.DurableCommit < result.CompactedThrough || result.RaftApplied < result.CompactedThrough ||
		result.RaftApplied > result.RaftLast || result.RaftLast < result.DurableCommit {
		return errors.New("Meta returned an invalid Raft WAL compaction description")
	}
	return nil
}
