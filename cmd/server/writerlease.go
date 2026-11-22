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

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"

	lfhflag "github.com/lfhy/flag"
)

// writerleaseCommand is the authenticated operator surface for durable writer
// leases. It never opens the Authority or Manager directly: every mutation is
// authorized and serialized by the serving Meta's Raft gate.
type writerleaseCommand struct {
	gatewayOptions conf.GatewayOptions
	action         string
	config         string
	server         string
	timeout        time.Duration
	id             string
	reason         string
	namespaceID    string
	writerID       string
	sessionID      string
	handleID       string
	epoch          uint64
	fence          uint64
	expectedFence  uint64
	fileID         uint64
	rangeStart     int64
	rangeEnd       int64
	limit          int
	rangeSpecified bool
}

func (c *writerleaseCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server writerlease requires list, revoke or fence")
	}
	c.action, args = args[0], args[1:]
	if c.action != "list" && c.action != "revoke" && c.action != "fence" {
		return errors.New("server writerlease action must be list, revoke or fence")
	}
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs server writerlease "+c.action, lfhflag.ContinueOnError)
	f.ConfigFiles(configPath).Name("config").Alias("c")
	f.StringConfigVar(&c.config, "cluster-config", "writerlease", "credentials", "", "admin.json identity")
	f.StringConfigVar(&c.server, "server", "writerlease", "server", "", "Meta/Gateway URL; defaults to the identity meta_server")
	f.DurationConfigVar(&c.timeout, "timeout", "writerlease", "timeout", 30*time.Second, "whole RPC deadline")
	originalGateway := c.gatewayOptions
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", clusterruntime.GatewayDefault(originalGateway), "gateway base URL")

	switch c.action {
	case "list":
		f.IntVar(&c.limit, "limit", writerlease.DefaultListLimit, "maximum leases in this one page")
		c.bindSelector(f)
	case "revoke":
		f.StringVar(&c.id, "id", "", "exact lease ID")
		f.Uint64Var(&c.epoch, "epoch", 0, "observed lease epoch")
		f.Uint64Var(&c.fence, "fence", 0, "observed writerlease fence")
		f.StringVar(&c.reason, "reason", "", "operator reason recorded in the revoke event")
		c.bindSelector(f)
	case "fence":
		f.Uint64Var(&c.expectedFence, "expected-fence", 0, "observed writerlease fence")
		f.StringVar(&c.reason, "reason", "", "operator reason recorded in the fence event")
	}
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
		return errors.New("server writerlease does not accept positional arguments")
	}
	if c.config == "" || c.timeout <= 0 {
		return errors.New("server writerlease requires an admin cluster config and positive timeout")
	}
	if c.server != "" {
		if _, err := conf.NormalizeBaseURL(c.server, false); err != nil {
			return err
		}
	}
	seen := make(map[string]bool)
	f.Visit(func(flag *lfhflag.Flag) { seen[flag.Name] = true })
	c.rangeSpecified = seen["range-start"] || seen["range-end"]
	switch c.action {
	case "list":
		if c.limit < 1 || c.limit > writerlease.DefaultMax {
			return errors.New("writerlease list limit must be 1..4096")
		}
		if err := c.validateSelector(seen); err != nil {
			return err
		}
	case "revoke":
		exact := seen["id"] || seen["epoch"] || seen["fence"]
		selector := c.namespaceID != "" || c.fileID != 0 || c.writerID != "" || c.sessionID != "" || c.handleID != "" || c.rangeSpecified
		if exact {
			if strings.TrimSpace(c.id) == "" || c.epoch == 0 || c.fence == 0 || selector {
				return errors.New("exact revoke requires nonzero {id, epoch, fence} and no selector")
			}
		} else {
			if !selector {
				return errors.New("selector revoke requires at least one selector")
			}
		}
		if err := c.validateSelector(seen); err != nil {
			return err
		}
		if strings.TrimSpace(c.reason) == "" {
			return errors.New("writerlease revoke requires a reason")
		}
		c.reason = strings.TrimSpace(c.reason)
	case "fence":
		if c.expectedFence == 0 {
			return errors.New("writerlease fence requires the observed nonzero generation")
		}
		if strings.TrimSpace(c.reason) == "" {
			return errors.New("writerlease fence requires a reason")
		}
		c.reason = strings.TrimSpace(c.reason)
	}
	return nil
}

func (c *writerleaseCommand) bindSelector(f *lfhflag.FlagSet) {
	f.StringVar(&c.namespaceID, "namespace-id", "", "namespace ID selector")
	f.Uint64Var(&c.fileID, "file-id", 0, "inode selector; requires namespace-id")
	f.StringVar(&c.writerID, "writer-id", "", "writer identity selector")
	f.StringVar(&c.sessionID, "session-id", "", "session selector")
	f.StringVar(&c.handleID, "handle-id", "", "handle selector")
	f.Int64Var(&c.rangeStart, "range-start", 0, "half-open range start; requires range-end")
	f.Int64Var(&c.rangeEnd, "range-end", 0, "half-open range end; requires range-start")
}

func (c *writerleaseCommand) validateSelector(seen map[string]bool) error {
	if seen["namespace-id"] && c.namespaceID == "" {
		return errors.New("writerlease selector namespace ID cannot be empty")
	}
	if seen["writer-id"] && c.writerID == "" {
		return errors.New("writerlease selector writer ID cannot be empty")
	}
	if seen["session-id"] && c.sessionID == "" {
		return errors.New("writerlease selector session ID cannot be empty")
	}
	if seen["handle-id"] && c.handleID == "" {
		return errors.New("writerlease selector handle ID cannot be empty")
	}
	if seen["range-start"] != seen["range-end"] {
		return errors.New("writerlease range selects both --range-start and --range-end")
	}
	if c.rangeSpecified && (c.rangeStart < 0 || c.rangeEnd <= c.rangeStart) {
		return errors.New("writerlease range must be nonempty and nonnegative")
	}
	if (c.fileID != 0 || c.rangeSpecified) && c.namespaceID == "" {
		return errors.New("writerlease file/range selector requires --namespace-id")
	}
	return nil
}

func (c *writerleaseCommand) selector() writerlease.Selector {
	selector := writerlease.Selector{
		NamespaceID: c.namespaceID,
		FileID:      c.fileID,
		WriterID:    c.writerID,
		SessionID:   c.sessionID,
		HandleID:    c.handleID,
	}
	if c.rangeSpecified {
		selector.Range = &writerlease.Span{Start: c.rangeStart, End: c.rangeEnd}
	}
	return selector
}

func (c *writerleaseCommand) Run(...string) error {
	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *writerleaseCommand) run(ctx context.Context, output io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("writerlease administration requires admin credentials")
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

	switch c.action {
	case "list":
		var result writerlease.ListResult
		if err := rpc.Call(ctx, writerlease.MethodList, writerlease.ListRequest{Selector: c.selector(), Limit: c.limit}, &result); err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(result)
	case "revoke":
		var result writerlease.RevokeResult
		request := writerlease.RevokeRequest{ID: c.id, Epoch: c.epoch, Fence: c.fence, Reason: c.reason}
		if c.id == "" {
			request.Selector = c.selector()
		}
		if err := rpc.Call(ctx, writerlease.MethodRevoke, request, &result); err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(result)
	case "fence":
		var result writerlease.FenceResult
		if err := rpc.Call(ctx, writerlease.MethodFence, writerlease.FenceRequest{ExpectedFence: c.expectedFence, Reason: c.reason}, &result); err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(result)
	default:
		return errors.New("unknown writerlease action")
	}
}
