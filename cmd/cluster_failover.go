package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/clustermeta"
	lfhflag "github.com/lfhy/flag"
)

// metaSupervisorCommand owns only the Meta subprocess it creates. Detection
// requests external fencing; only runPromote's durable fence proof can advance
// the transition. The replacement command must reconcile the published fresh
// standby config idempotently before normal recovery can serve any client.
type metaSupervisorCommand struct {
	gatewayOptions                                                   GlobalGatewayOptions
	state, fence, provision, replacementConfig, replacementDirectory string
	peer, promotedServer                                             string
	failureTimeout, probeInterval, operationTimeout                  time.Duration
	metaArgs                                                         []string
	meta                                                             serverCommand
}

func (*metaSupervisorCommand) Name() string { return "supervise" }
func (*metaSupervisorCommand) Help() string {
	return "监督本机Meta备用进程：外部fencing、重建同步副本后自动切换"
}

func (c *metaSupervisorCommand) Init(args ...string) error {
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
	f := lfhflag.NewFlagSet("compactfs server supervise", lfhflag.ContinueOnError)
	path, err := DefaultConfigPath()
	if err != nil {
		return err
	}
	f.ConfigFiles(path).Name("config").Alias("c")
	f.StringConfigVar(&c.state, "supervisor-state", "meta.supervisor", "state", "", "监督器持久状态；默认Meta authority目录旁.supervisor.db")
	f.StringConfigVar(&c.fence, "fence-command", "meta.supervisor", "fence_command", "", "真实隔离旧主的命令JSON数组，不执行shell")
	f.StringConfigVar(&c.provision, "provision-command", "meta.supervisor", "provision_command", "", "幂等部署替换同步standby的命令JSON数组")
	f.StringConfigVar(&c.replacementConfig, "replacement-config", "meta.supervisor", "replacement_config", "", "被隔离旧主的独立角色JSON配置")
	f.StringConfigVar(&c.replacementDirectory, "replacement-directory", "meta.supervisor", "replacement_directory", "", "发布替换standby配置的新目录")
	f.StringConfigVar(&c.peer, "peer", "meta.supervisor", "peer", "", "替换standby的http(s)地址")
	f.StringConfigVar(&c.promotedServer, "promoted-server", "meta.supervisor", "promoted_server", "", "本机提升后的http(s)地址，供standby和健康检查")
	f.DurationConfigVar(&c.failureTimeout, "failure-timeout", "meta.supervisor", "failure_timeout", 15*time.Second, "主节点连续不可达多久后执行真实fencing")
	f.DurationConfigVar(&c.probeInterval, "probe-interval", "meta.supervisor", "probe_interval", time.Second, "检测及同阶段重试间隔")
	f.DurationConfigVar(&c.operationTimeout, "operation-timeout", "meta.supervisor", "operation_timeout", 5*time.Minute, "单次fencing/替换部署/恢复的最长时间")
	if !serviceHelpRequested(options) && separator >= 0 {
		// The selected config also reaches the child unless it explicitly
		// selects another file; both parsers retain service-layer priority.
		ownConfig, childConfig := supervisorConfigArgs(options), supervisorConfigArgs(c.metaArgs)
		if len(childConfig) == 0 && len(ownConfig) > 0 {
			c.metaArgs = append(append([]string(nil), ownConfig...), c.metaArgs...)
		}
		if len(ownConfig) == 0 && len(childConfig) > 0 {
			options = append(append([]string(nil), childConfig...), options...)
		}
		selectorArgs := append(append([]string(nil), c.metaArgs...), options...)
		info, err := loadServiceConfig("meta", 7410, selectorArgs)
		if err != nil {
			return err
		}
		f.ConfigFiles(info.globalPath, info.PublicPath, info.InstancePath).Name("config")
	}
	if err := f.Parse(options); err != nil {
		return err
	}
	if separator < 0 || len(c.metaArgs) == 0 || len(f.Args()) != 0 {
		return errors.New("supervise需要 -- 后完整的server meta参数，例如 -- --cluster-config meta-b.json --metadata standby.db --listen 127.0.0.1:7412")
	}
	if c.fence == "" || c.provision == "" || c.replacementConfig == "" || c.replacementDirectory == "" || c.peer == "" || c.promotedServer == "" || c.failureTimeout <= 0 || c.probeInterval <= 0 || c.operationTimeout <= 0 {
		return errors.New("supervise必须配置真实fence-command、provision-command、replacement-config、replacement-directory、peer、promoted-server及正数超时")
	}
	for _, value := range []string{c.fence, c.provision} {
		if _, err := supervisorCommand(value); err != nil {
			return err
		}
	}
	for _, value := range []string{c.peer, c.promotedServer} {
		if _, err := clusterBaseURL(value, false); err != nil {
			return err
		}
	}
	c.meta = serverCommand{gatewayOptions: c.gatewayOptions}
	if err := c.meta.Init(append([]string{"meta"}, c.metaArgs...)...); err != nil {
		return err
	}
	// --peer belongs to the next generation; a user-supplied child --peer would
	// otherwise keep overriding the atomically promoted role config on restart.
	if c.meta.peerServer != "" {
		return errors.New("supervised Meta的peer由角色配置与supervisor管理，不能在 -- 后覆盖")
	}
	if c.state == "" {
		c.state = c.meta.authorityPath() + ".supervisor.db"
	}
	return nil
}

func supervisorConfigArgs(args []string) []string {
	selected := serviceSelectorArgs(args)
	var result []string
	for i := 0; i < len(selected); i++ {
		name, _, equal := strings.Cut(strings.TrimLeft(selected[i], "-"), "=")
		if name == "c" || name == "config" {
			result = append(result, selected[i])
			if !equal && i+1 < len(selected) {
				i++
				result = append(result, selected[i])
			}
		} else if !equal && i+1 < len(selected) {
			i++
		}
	}
	return result
}

func supervisorCommand(value string) ([]string, error) {
	var argv []string
	if err := json.Unmarshal([]byte(value), &argv); err != nil || len(argv) == 0 || argv[0] == "" {
		return nil, errors.New("fencing/provision命令必须是非空可执行文件JSON数组")
	}
	switch filepath.Base(argv[0]) {
	case "sh", "bash", "dash", "zsh", "fish", "cmd", "powershell", "true", "false", "echo":
		return nil, errors.New("fencing/provision必须调用实际外部程序，不能使用shell或空操作")
	}
	return argv, nil
}

func (c *metaSupervisorCommand) Run(...string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return c.run(ctx)
}

func (c *metaSupervisorCommand) run(ctx context.Context) (result error) {
	cfg, err := cluster.LoadConfig(expandUser(c.meta.config))
	if err != nil {
		return err
	}
	if cfg.Role != "meta" || cfg.ReplicaID == "" || cfg.PeerReplicaID == "" || (cfg.AuthorityRole != string(cm.Follower) && cfg.AuthorityRole != string(cm.Leader)) {
		return errors.New("supervise只接管严格同步双Meta中的本机备用配置")
	}
	if cfg.AuthorityRole != string(cm.Follower) {
		if _, err := os.Stat(expandUser(c.state)); err != nil {
			return errors.New("主节点必须有本监督器的持久切换记录，不能作为新监督器接管")
		}
	}
	replacement, err := cluster.LoadConfig(expandUser(c.replacementConfig))
	if err != nil {
		return err
	}
	if replacement.Role != "meta" || replacement.ClusterID != cfg.ClusterID || replacement.ReplicaID != cfg.PeerReplicaID {
		return errors.New("replacement-config必须是该备用节点的旧主身份")
	}
	fence, _ := supervisorCommand(c.fence)
	provision, _ := supervisorCommand(c.provision)
	oldServer, err := clusterBaseURL(replacement.MetaServer, false)
	if err != nil {
		return err
	}
	// Before promotion PeerServer is the direct old-primary endpoint; MetaServer
	// may be a gateway whose route is about to change.
	if cfg.AuthorityRole == string(cm.Follower) {
		oldServer, err = clusterBaseURL(cfg.PeerServer, false)
	}
	if err != nil {
		return err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	child := &ownedMetaChild{}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, child.stop(stop))
	}()
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	childArgs := []string{"server", "meta"}
	if c.gatewayOptions.Explicit {
		childArgs = append([]string{"-gw", c.gatewayOptions.Gateway}, childArgs...)
	}
	childArgs = append(childArgs, c.metaArgs...)
	controller, err := cm.NewFailoverController(cm.FailoverConfig{
		StatePath: expandUser(c.state), ClusterID: cfg.ClusterID, ReplicaID: cfg.ReplicaID, OldLeaderID: replacement.ReplicaID, NewPeerID: replacement.ReplicaID, Epoch: cfg.AuthEpoch,
		FenceCommand: fence, ProvisionCommand: provision, FailureTimeout: c.failureTimeout, ProbeInterval: c.probeInterval, OperationTimeout: c.operationTimeout,
		Probe: func(probe context.Context) error {
			if err := child.start(executable, childArgs); err != nil {
				return err
			}
			return supervisorHealth(probe, httpClient, oldServer, nil)
		},
		StopReplica: child.stop,
		Promote: func(promote context.Context, transition cm.FailoverTransition) (cm.FenceProof, error) {
			current, err := cluster.LoadConfig(expandUser(c.meta.config))
			if err != nil {
				return cm.FenceProof{}, err
			}
			command := c.meta
			command.action, command.fenceCommand = "promote", c.fence
			command.newEpoch, command.newIncarnation = transition.Epoch, transition.Incarnation
			command.replacementConfig, command.replacementDirectory = c.replacementConfig, c.replacementDirectory
			command.newPeerReplica, command.peerServer, command.promotedServer = replacement.ReplicaID, c.peer, c.promotedServer
			if err := command.runPromote(cm.WithFailoverTransition(promote, transition), current); err != nil {
				return cm.FenceProof{}, err
			}
			file, err := os.Open(filepath.Join(c.meta.authorityPath(), "authority.db"))
			if err != nil {
				return cm.FenceProof{}, err
			}
			status, inspect := cm.InspectRecord(file)
			if err := errors.Join(inspect, file.Close()); err != nil {
				return cm.FenceProof{}, err
			}
			if status.Epoch != transition.Epoch || status.Incarnation != transition.Incarnation || status.Role != cm.Leader {
				return cm.FenceProof{}, cm.ErrDiverged
			}
			return cm.ReadFenceProof(c.meta.authorityPath(), status.FenceID)
		},
		StartLeader: func(start context.Context, transition cm.FailoverTransition) error {
			if transition.Phase == "serving" {
				if err := supervisorHealth(start, httpClient, c.promotedServer, &transition); err == nil {
					return nil
				}
				// Restart this same owned leader after an indeterminate commit;
				// normal Recover reconciles its WAL before reopening admission.
				if err := child.stop(start); err != nil {
					return err
				}
			}
			if err := child.start(executable, childArgs); err != nil {
				return err
			}
			tick := time.NewTicker(100 * time.Millisecond)
			defer tick.Stop()
			for {
				if err := supervisorHealth(start, httpClient, c.promotedServer, &transition); err == nil {
					return nil
				}
				if done, err := child.exited(); done {
					return fmt.Errorf("promoted Meta exited before recovery/gate ACK: %w", err)
				}
				select {
				case <-start.Done():
					stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					return errors.Join(start.Err(), child.stop(stop))
				case <-tick.C:
				}
			}
		},
		OnError: func(err error) { fmt.Fprintf(os.Stderr, "compactfs supervisor: %v\n", err) },
	})
	if err != nil {
		return err
	}
	defer controller.Close()
	if controller.State().Phase == "monitoring" {
		if err := child.start(executable, childArgs); err != nil {
			return err
		}
	}
	if err := controller.Run(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	// Once promoted, restarts retain the same epoch and still run strict peer
	// recovery. Further failover is the replacement's supervisor responsibility.
	tick := time.NewTicker(c.probeInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			step, cancel := context.WithTimeout(ctx, c.operationTimeout)
			_, err := controller.Step(step)
			cancel()
			if err != nil {
				fmt.Fprintf(os.Stderr, "compactfs supervisor restart: %v\n", err)
			}
		}
	}
}

func supervisorHealth(ctx context.Context, client *http.Client, base string, transition *cm.FailoverTransition) error {
	path := "/healthz"
	if transition != nil {
		path = "/replicaz"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+path, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Meta health: HTTP %d", resp.StatusCode)
	}
	if transition != nil {
		var status cm.Status
		if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&status); err != nil {
			return err
		}
		if status.ClusterID != transition.ClusterID || status.NodeID != transition.ReplicaID || status.Epoch != transition.Epoch || status.Incarnation != transition.Incarnation || status.FenceID != transition.FenceID || !status.Active || !status.Ready || status.Role != cm.Leader {
			return cm.ErrNotReady
		}
	} else {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	}
	return nil
}

// ownedMetaChild never adopts a PID or process found through discovery.
type ownedMetaChild struct {
	mu      sync.Mutex
	command *exec.Cmd
	done    chan struct{}
	err     error
}

func (p *ownedMetaChild) start(executable string, args []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.command != nil {
		select {
		case <-p.done:
		default:
			return nil
		}
	}
	command := exec.Command(executable, args...)
	if err := configureSupervisedProcess(command); err != nil {
		return err
	}
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	if err := command.Start(); err != nil {
		return err
	}
	p.command, p.done, p.err = command, make(chan struct{}), nil
	done := p.done
	go func() {
		err := command.Wait()
		p.mu.Lock()
		p.err = err
		close(done)
		p.mu.Unlock()
	}()
	return nil
}
func (p *ownedMetaChild) exited() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.command == nil {
		return true, errors.New("Meta child not running")
	}
	select {
	case <-p.done:
		return true, p.err
	default:
		return false, nil
	}
}
func (p *ownedMetaChild) stop(ctx context.Context) error {
	p.mu.Lock()
	command, done := p.command, p.done
	p.mu.Unlock()
	if command == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	default:
	}
	_ = command.Process.Signal(os.Interrupt)
	grace := time.NewTimer(3 * time.Second)
	defer grace.Stop()
	select {
	case <-done:
		return nil
	case <-grace.C:
	case <-ctx.Done():
	}
	if err := command.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
