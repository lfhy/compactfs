package auth

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// Command owns the cpfs auth command and its component lifetimes.
type Command struct {
	migrationSource                                      *authMigrationSourceCommand
	raftRecovery                                         *authRaftInitCommand
	manage                                               *authManageCommand
	promotion                                            *authPromotionCommand
	ha                                                   *authHAOptions
	gatewayOptions                                       conf.GatewayOptions
	port                                                 int
	host, advertise, config, state, key, authorityConfig string
	consensusOverride                                    clusterruntime.ConsensusOverrideOptions
}

func (*Command) Name() string { return "auth" }

func (*Command) Help() string {
	return "独立身份认证和 STS 签发服务，通过 -gw 注册"
}

func (c *Command) Init(args ...string) error {
	if len(args) > 0 && args[0] == "migration-source" {
		c.migrationSource = &authMigrationSourceCommand{}
		return c.migrationSource.Init(args[1:]...)
	}
	if len(args) > 0 && args[0] == "raft-init" {
		c.raftRecovery = &authRaftInitCommand{}
		return c.raftRecovery.Init(args[1:]...)
	}
	if len(args) > 0 && args[0] == "promote" {
		c.promotion = &authPromotionCommand{}
		return c.promotion.Init(args[1:]...)
	}
	if len(args) > 0 && (args[0] == "namespace" || args[0] == "key" || args[0] == "backup") {
		c.manage = &authManageCommand{gatewayOptions: c.gatewayOptions}
		return c.manage.Init(args...)
	}
	f, info, err := conf.ServiceFlagSet("auth", 7430)
	if err != nil {
		return err
	}
	defaultConfig, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	originalGateway := c.gatewayOptions
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", clusterruntime.GatewayDefault(originalGateway), "接入网关")
	c.ha = bindAuthHAFlags(f)
	f.IntConfigVar(&c.port, "port", "auth", "port", 7430, "Auth 监听端口")
	f.StringConfigVar(&c.host, "host", "auth", "host", "127.0.0.1", "监听 IP")
	f.StringConfigVar(&c.advertise, "advertise", "auth", "advertise", "", "网关可达的 Auth 地址")
	f.StringConfigVar(&c.config, "cluster-config", "auth", "credentials", filepath.Join(filepath.Dir(defaultConfig), "cluster", "auth.json"), "server init 生成的 auth.json")
	f.StringConfigVar(&c.authorityConfig, "authority-config", "auth", "authority_config", "", "提升后用于核对新代数的 Meta 配置")
	f.StringConfigVar(&c.state, "state", "auth", "state", "", "持久认证代数数据库；默认凭据目录/auth-PORT.db")
	f.StringConfigVar(&c.key, "mesh-key", "cluster", "mesh_key", "", "网关管理共享密钥")
	clusterruntime.BindConsensusOverrideFlags(f, "auth", &c.consensusOverride)
	if err := info.Parse(f, args); err != nil {
		return err
	}
	if originalGateway.FromCLI {
		c.gatewayOptions.Gateway = originalGateway.Gateway
	}
	c.gatewayOptions.Gateway, err = clusterruntime.GatewayURL(c.gatewayOptions.Gateway)
	if err != nil {
		return err
	}
	if len(f.Args()) != 0 || c.port < 1 || c.port > 65535 {
		return errors.New("auth 需要有效 -port 且不接受位置参数")
	}
	return nil
}

func (c *Command) Run(...string) error {
	if c.migrationSource != nil {
		return c.migrationSource.Run()
	}
	if c.raftRecovery != nil {
		return c.raftRecovery.Run()
	}
	if c.manage != nil {
		return c.manage.Run()
	}
	if c.promotion != nil {
		return c.promotion.Run()
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return c.run(ctx)
}

func (c *Command) run(ctx context.Context) (result error) {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if err := clusterruntime.ApplyConsensusOverride(&cfg, c.consensusOverride); err != nil {
		return err
	}
	if c.authorityConfig != "" {
		authority, err := cluster.LoadConfig(conf.ExpandUser(c.authorityConfig))
		if err != nil {
			return err
		}
		if authority.Role != "meta" || authority.ClusterID != cfg.ClusterID || authority.MetaNodeID != cfg.MetaNodeID {
			return errors.New("authority-config 必须属于同一集群的 Meta")
		}
		cfg.AuthEpoch, cfg.Incarnation = authority.AuthEpoch, authority.Incarnation
	}
	state := conf.ExpandUser(c.state)
	if state == "" {
		state = filepath.Join(filepath.Dir(conf.ExpandUser(c.config)), fmt.Sprintf("auth-%d.db", c.port))
	}
	if cfg.Consensus != nil {
		return c.runRaftAuth(ctx, cfg, state)
	}
	if c.ha != nil && c.ha.config != "" {
		return c.runPairedAuth(ctx, cfg, state, c.ha)
	}
	auth, err := clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: state})
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result = errors.Join(result, auth.Close(stop))
	}()
	listener, err := net.Listen("tcp", net.JoinHostPort(c.host, strconv.Itoa(c.port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	address, err := clusterruntime.Advertise(listener.Addr(), c.advertise)
	if err != nil {
		return err
	}
	stop := clusterruntime.RegisterGateway(ctx, c.gatewayOptions.Gateway, c.key, clustergateway.Registration{ID: "auth", Kind: "auth", Role: "leader", Endpoint: address, ClusterID: cfg.ClusterID, Epoch: cfg.AuthEpoch, Region: cfg.Region})
	defer stop()
	fmt.Fprintf(os.Stderr, "compactfs auth listen=%s gateway=%s epoch=%d\n", listener.Addr(), c.gatewayOptions.Gateway, cfg.AuthEpoch)
	return clusterruntime.ServeListener(ctx, listener, auth)
}
