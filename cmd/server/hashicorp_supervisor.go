package server

import (
	"context"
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

const hashicorpSupervisorPollInterval = 20 * time.Millisecond

// hashicorpMetaSupervisorCommand owns exactly one HashiCorp-backed Meta child.
// Consensus elects leaders; this process only restarts the same identity after
// an unexpected child exit. It never adopts an unowned PID or performs the
// paired-Meta fencing/replacement sequence.
type hashicorpMetaSupervisorCommand struct {
	gatewayOptions                    conf.GatewayOptions
	restartBackoff, restartBackoffMax time.Duration
	stableAfter                       time.Duration
	metaArgs                          []string
	meta                              Command
}

func (*hashicorpMetaSupervisorCommand) Name() string { return "supervise-hashicorp" }
func (*hashicorpMetaSupervisorCommand) Help() string {
	return "监督本机HashiCorp Meta子进程：同一身份异常退出后按有界退避重启"
}

func (c *hashicorpMetaSupervisorCommand) Init(args ...string) error {
	separator := -1
	for i, arg := range args {
		if arg == "--" {
			separator = i
			break
		}
	}
	options := args
	if separator >= 0 {
		options, c.metaArgs = args[:separator], append([]string(nil), args[separator+1:]...)
	}
	f := lfhflag.NewFlagSet("compactfs server supervise-hashicorp", lfhflag.ContinueOnError)
	path, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f.ConfigFiles(path).Name("config").Alias("c")
	f.DurationConfigVar(&c.restartBackoff, "restart-backoff", "meta.hashicorp_supervisor", "restart_backoff", 200*time.Millisecond, "异常退出后的首次重启等待")
	f.DurationConfigVar(&c.restartBackoffMax, "restart-backoff-max", "meta.hashicorp_supervisor", "restart_backoff_max", 30*time.Second, "连续异常退出的最大重启等待")
	f.DurationConfigVar(&c.stableAfter, "stable-after", "meta.hashicorp_supervisor", "stable_after", 30*time.Second, "子进程连续运行多久后重置重启退避")
	selectorCommand := Command{action: "meta", gatewayOptions: c.gatewayOptions}
	schema, err := selectorCommand.flagSet()
	if err != nil {
		return err
	}
	if !conf.HelpRequested(schema, options) && separator >= 0 {
		ownConfig, childConfig := conf.ConfigArguments(schema, options), conf.ConfigArguments(schema, c.metaArgs)
		if len(childConfig) == 0 && len(ownConfig) > 0 {
			c.metaArgs = append(append([]string(nil), ownConfig...), c.metaArgs...)
		}
		if len(ownConfig) == 0 && len(childConfig) > 0 {
			options = append(append([]string(nil), childConfig...), options...)
		}
		selectorArgs := append(append([]string(nil), c.metaArgs...), options...)
		info, err := conf.NewServiceConfig("meta", 7410)
		if err != nil {
			return err
		}
		if err := info.Select(schema, selectorArgs); err != nil {
			return err
		}
		f.ConfigFiles(info.GlobalPath, info.PublicPath, info.InstancePath).Name("config")
	}
	if err := f.Parse(options); err != nil {
		return err
	}
	if separator < 0 || len(c.metaArgs) == 0 || len(f.Args()) != 0 {
		return errors.New("supervise-hashicorp需要 -- 后完整的server meta参数，例如 -- --cluster-config meta.json --listen 127.0.0.1:7412")
	}
	if c.restartBackoff < time.Millisecond || c.restartBackoffMax < c.restartBackoff || c.restartBackoffMax > time.Minute || c.stableAfter < time.Millisecond || c.stableAfter > time.Hour {
		return errors.New("supervise-hashicorp要求 1ms<=restart-backoff<=restart-backoff-max<=1m 且 1ms<=stable-after<=1h")
	}
	c.meta = Command{gatewayOptions: c.gatewayOptions}
	if err := c.meta.Init(append([]string{"meta"}, c.metaArgs...)...); err != nil {
		return err
	}
	if c.meta.peerServer != "" {
		return errors.New("HashiCorp supervised Meta不能覆盖--peer；成员身份来自consensus配置")
	}
	return nil
}

func (c *hashicorpMetaSupervisorCommand) Run(...string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return c.run(ctx)
}

func (c *hashicorpMetaSupervisorCommand) run(ctx context.Context) (result error) {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.meta.config))
	if err != nil {
		return err
	}
	if err := clusterruntime.ApplyConsensusOverride(&cfg, c.meta.consensusOverride); err != nil {
		return err
	}
	if cfg.Role != "meta" || !clusterruntime.UsesHashicorpConsensus(cfg) {
		return errors.New("supervise-hashicorp只接管显式hashicorp-raft Meta配置")
	}
	if c.meta.authorityControlOnly {
		return errors.New("supervise-hashicorp不接管control-only恢复进程")
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	childArgs := []string{"server", "meta"}
	if c.gatewayOptions.Explicit {
		childArgs = append([]string{"-gw", c.gatewayOptions.Gateway}, childArgs...)
	}
	childArgs = append(childArgs, c.metaArgs...)
	child := &ownedMetaChild{}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, child.stop(stop))
	}()
	return superviseHashiCorpMetaProcess(ctx, child, executable, childArgs, os.Stderr, c.restartBackoff, c.restartBackoffMax, c.stableAfter)
}

type supervisedHashiCorpMetaProcess interface {
	start(string, []string) error
	exited() (bool, error)
	stop(context.Context) error
	pid() int
}

// superviseHashiCorpMetaProcess starts the same owned child until ctx ends.
// A long-running child resets the backoff; immediate failures grow it from the
// configured base up to the configured cap. Restarting a process is not a
// leadership transfer, quorum proof, or substitute for an external operator.
func superviseHashiCorpMetaProcess(ctx context.Context, child supervisedHashiCorpMetaProcess, executable string, args []string, output io.Writer, baseDelay, maxDelay, stableAfter time.Duration) error {
	if child == nil {
		return errors.New("HashiCorp Meta supervisor child required")
	}
	if executable == "" || len(args) == 0 {
		return errors.New("HashiCorp Meta supervisor executable and arguments required")
	}
	if baseDelay <= 0 || maxDelay < baseDelay || stableAfter <= 0 {
		return errors.New("HashiCorp Meta supervisor restart bounds are invalid")
	}
	delay := baseDelay
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil
		}
		startedAt := time.Now()
		startErr := child.start(executable, args)
		if startErr == nil && output != nil {
			fmt.Fprintf(output, "compactfs HashiCorp Meta supervisor started attempt=%d child_pid=%d\n", attempt, child.pid())
		}
		if startErr == nil {
			ticker := time.NewTicker(hashicorpSupervisorPollInterval)
		waitForExit:
			for {
				select {
				case <-ctx.Done():
					ticker.Stop()
					return nil
				case <-ticker.C:
					exited, exitErr := child.exited()
					if !exited {
						continue
					}
					ticker.Stop()
					if output != nil {
						fmt.Fprintf(output, "compactfs HashiCorp Meta supervisor child exited attempt=%d ran=%s err=%v\n", attempt, time.Since(startedAt).Round(time.Millisecond), exitErr)
					}
					if time.Since(startedAt) >= stableAfter {
						delay = baseDelay
					}
					break waitForExit
				}
			}
		} else if output != nil {
			fmt.Fprintf(output, "compactfs HashiCorp Meta supervisor start attempt=%d failed: %v\n", attempt, startErr)
		}
		if err := ctx.Err(); err != nil {
			return nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil
		case <-timer.C:
		}
		if delay < maxDelay {
			delay *= 2
			if delay > maxDelay {
				delay = maxDelay
			}
		}
	}
}
