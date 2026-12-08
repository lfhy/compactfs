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

// deletionFenceCommand inspects and explicitly clears the replicated
// publication fence left by an interrupted online GC. Clearing requires the
// exact id and epoch read from status; there is no "clear whatever is active"
// form, no TTL and no automatic rollback. The operator must first establish
// that no old Meta GC process is still running.
type deletionFenceCommand struct {
	action, config, server, id string
	epoch                      uint64
	timeout                    time.Duration
}

func (c *deletionFenceCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server deletion-fence requires status or end")
	}
	c.action, args = args[0], args[1:]
	if c.action != "status" && c.action != "end" {
		return errors.New("server deletion-fence action must be status or end")
	}
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server deletion-fence "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "deletion_fence", "credentials", "", "admin.json identity")
	f.StringConfigVar(&c.server, "server", "deletion_fence", "server", "", "Meta URL; defaults to the identity meta_server")
	f.DurationConfigVar(&c.timeout, "timeout", "deletion_fence", "timeout", 30*time.Second, "whole RPC deadline")
	if c.action == "end" {
		f.StringConfigVar(&c.id, "id", "deletion_fence", "id", "", "exact active fence id from status")
		f.Uint64ConfigVar(&c.epoch, "epoch", "deletion_fence", "epoch", 0, "exact active fence epoch from status")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("server deletion-fence does not accept positional arguments")
	}
	if c.config == "" || c.timeout <= 0 {
		return errors.New("server deletion-fence requires an admin cluster config and positive timeout")
	}
	if c.server != "" {
		if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
			return err
		}
	}
	if c.action == "end" && (c.id == "" || c.epoch == 0) {
		return errors.New("server deletion-fence end requires --id and --epoch from status")
	}
	return nil
}

func (c *deletionFenceCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *deletionFenceCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("deletion fence control requires admin credentials")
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
	var result cm.DeletionFenceAdminResult
	if c.action == "status" {
		err = rpc.Call(ctx, cm.MethodDeletionFenceStatus, struct{}{}, &result)
	} else {
		err = rpc.Call(ctx, cm.MethodDeletionFenceEnd, cm.DeletionFenceEndRequest{ID: c.id, Epoch: c.epoch}, &result)
	}
	if err != nil {
		return err
	}
	if c.action == "end" {
		if result.Fence != nil {
			return fmt.Errorf("deletion fence %s epoch %d is still active after end", result.Fence.ID, result.Fence.Epoch)
		}
		if err := publishDeletionFenceResult(result, output); err != nil {
			return err
		}
		return nil
	}
	return publishDeletionFenceResult(result, output)
}

func publishDeletionFenceResult(result cm.DeletionFenceAdminResult, output io.Writer) error {
	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(output, string(encoded))
	return err
}
