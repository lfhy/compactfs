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
	cm "github.com/lfhy/compactfs/fs/cluster/authority"

	lfhflag "github.com/lfhy/flag"
)

// servingDrainCommand exposes the authenticated per-member serving-drain
// lifecycle. Begin must reach the target member itself because only that
// process owns its Files barrier; end must reach the current Authority leader.
// Begin may additionally name the exact applied migration hold
// (--migration-id with --token) for a member whose serving generation was
// already retired by that fence; the contacted leader resolves the hold from
// applied consensus state and the two flags must be supplied together. The
// command never infers a drain from a timeout or clears one by name alone.
type servingDrainCommand struct {
	action, config, server string
	nodeID, id             string
	migrationID, token     string
	epoch                  uint64
	timeout                time.Duration
}

func (c *servingDrainCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server drain requires begin, status or end")
	}
	c.action, args = args[0], args[1:]
	if c.action != "begin" && c.action != "status" && c.action != "end" {
		return errors.New("server drain action must be begin, status or end")
	}
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server drain "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "serving_drain", "credentials", "", "admin.json identity")
	f.StringConfigVar(&c.server, "server", "serving_drain", "server", "", "exact Meta control URL; defaults to the identity meta_server")
	f.DurationConfigVar(&c.timeout, "timeout", "serving_drain", "timeout", 2*time.Minute, "whole RPC deadline")
	if c.action == "begin" {
		f.StringConfigVar(&c.migrationID, "migration-id", "serving_drain", "migration_id", "", "exact applied migration hold that retired this member's serving generation")
		f.StringConfigVar(&c.token, "token", "serving_drain", "token", "", "exact operation token of that applied migration hold")
	}
	if c.action == "end" {
		f.StringConfigVar(&c.nodeID, "node-id", "serving_drain", "node_id", "", "exact drained member NodeID from status")
		f.StringConfigVar(&c.id, "id", "serving_drain", "id", "", "exact active drain ID from status")
		f.Uint64ConfigVar(&c.epoch, "epoch", "serving_drain", "epoch", 0, "exact active drain epoch from status")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server drain does not accept positional arguments")
	}
	if c.config == "" || c.timeout <= 0 {
		return errors.New("server drain requires an admin cluster config and positive timeout")
	}
	if c.server != "" {
		if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
			return err
		}
	}
	if c.action == "begin" && (c.migrationID == "") != (c.token == "") {
		return errors.New("server drain begin requires both --migration-id and --token, or neither")
	}
	if c.action == "end" && (c.nodeID == "" || c.id == "" || c.epoch == 0) {
		return errors.New("server drain end requires --node-id, --id and --epoch from status")
	}
	return nil
}

func (c *servingDrainCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *servingDrainCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("serving drain control requires admin credentials")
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
	var method string
	var request any = struct{}{}
	switch c.action {
	case "begin":
		if c.migrationID != "" {
			method = cm.MethodServingDrainBeginUnderMigration
			request = cm.ServingDrainBeginUnderMigrationRequest{MigrationID: c.migrationID, Token: c.token}
		} else {
			method = cm.MethodServingDrainBegin
		}
	case "status":
		method = cm.MethodServingDrainStatus
	case "end":
		method = cm.MethodServingDrainEnd
		request = cm.ServingDrainEndRequest{NodeID: c.nodeID, ID: c.id, Epoch: c.epoch}
	}
	var result cm.ServingDrainAdminResult
	if err := rpc.Call(ctx, method, request, &result); err != nil {
		return err
	}
	if c.action == "begin" {
		if result.Drain == nil {
			return errors.New("serving drain begin returned no applied drain record")
		}
		if result.Drain.NodeID == "" || result.Drain.ID == "" || result.Drain.Epoch == 0 {
			return fmt.Errorf("serving drain begin returned an incomplete record: %+v", result.Drain)
		}
	}
	if c.action == "end" {
		for _, drain := range result.Drains {
			if drain.NodeID == c.nodeID && drain.ID == c.id && drain.Epoch == c.epoch {
				return fmt.Errorf("serving drain %s epoch %d is still active after end", c.id, c.epoch)
			}
		}
	}
	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(output, string(encoded))
	return err
}
