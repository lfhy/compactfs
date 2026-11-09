package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterauth"
	"github.com/lfhy/compactfs/fs/clustergateway"
)

type gwCommand struct {
	gatewayOptions                                         GlobalGatewayOptions
	action, target, host, advertise, upstream, key, region string
	port                                                   int
	peers                                                  []string
	instancePath                                           string
}

func (*gwCommand) Name() string { return "gw" }
func (*gwCommand) Help() string {
	return "启动对等网关，或 join TARGET 将当前 -gw 接入目标网关集群"
}
func (c *gwCommand) Init(args ...string) error {
	c.action = "serve"
	if len(args) > 0 && args[0] == "join" {
		c.action = "join"
		args = args[1:]
	}
	f, info, err := serviceFlagSet("gateway", 7420, args)
	if err != nil {
		return err
	}
	originalGateway := c.gatewayOptions
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", gatewayDefault(originalGateway), "默认接入网关")
	f.IntConfigVar(&c.port, "port", "gateway", "port", 7420, "网关监听端口")
	f.StringConfigVar(&c.host, "host", "gateway", "host", "127.0.0.1", "监听 IP")
	f.StringConfigVar(&c.advertise, "advertise", "gateway", "advertise", "", "其他网关可达的本机 HTTP(S) 地址")
	f.StringConfigVar(&c.region, "region", "gateway", "region", "", "可选网络区域标识；空服务区域继承此值")
	f.StringConfigVar(&c.upstream, "upstream", "gateway", "upstream", "", "可选旧版 Meta 上游")
	f.StringConfigVar(&c.key, "mesh-key", "cluster", "mesh_key", "", "可信内网可选的网关管理共享密钥")
	f.StringsConfigVar(&c.peers, "peers", "gateway", "peers", "", "启动时连接的对等网关地址")
	if err := info.Parse(f, args); err != nil {
		return err
	}
	if originalGateway.FromCLI {
		c.gatewayOptions.Gateway = originalGateway.Gateway
	}
	c.gatewayOptions.Gateway, err = clusterGatewayURL(c.gatewayOptions.Gateway)
	if err != nil {
		return err
	}
	if c.port < 1 || c.port > 65535 {
		return errors.New("port 范围为 1..65535")
	}
	c.instancePath, err = serviceInstancePath("gateway", c.port)
	if err != nil {
		return err
	}
	if c.action == "join" {
		if len(f.Args()) != 1 {
			return errors.New("gw join 需要目标网关地址：cpfs gw join -gw 当前地址 目标地址")
		}
		c.target, err = clusterGatewayURL(f.Args()[0])
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("gw 不接受位置参数；加入网关使用 gw join")
	}
	return nil
}
func (c *gwCommand) Run(...string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if c.action == "join" {
		call, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return clustergateway.Join(call, c.gatewayOptions.Gateway, c.target, c.key)
	}
	return c.run(ctx)
}
func (c *gwCommand) run(ctx context.Context) error {
	listener, err := net.Listen("tcp", net.JoinHostPort(c.host, strconv.Itoa(c.port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	address, err := serviceAdvertise(listener.Addr(), c.advertise)
	if err != nil {
		return err
	}
	gateway, err := clustergateway.New(clustergateway.Config{Advertise: address, Region: c.region, Upstream: c.upstream, Key: c.key, Peers: c.peers, OnPeers: func(peers []string) error { return saveGatewayPeers(c.instancePath, peers) }})
	if err != nil {
		return err
	}
	defer gateway.Close()
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- gateway.Run(life) }()
	defer func() { cancel(); <-done }()
	fmt.Fprintf(os.Stderr, "compactfs gateway listen=%s advertise=%s config=%s\n", listener.Addr(), address, c.instancePath)
	return serveClusterListener(life, listener, gateway)
}

type authCommand struct {
	raftRecovery                                         *authRaftInitCommand
	manage                                               *authManageCommand
	promotion                                            *authPromotionCommand
	ha                                                   *authHAOptions
	gatewayOptions                                       GlobalGatewayOptions
	port                                                 int
	host, advertise, config, state, key, authorityConfig string
}

func (*authCommand) Name() string { return "auth" }
func (*authCommand) Help() string {
	return "独立身份认证和 STS 签发服务，通过 -gw 注册"
}
func (c *authCommand) Init(args ...string) error {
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
	f, info, err := serviceFlagSet("auth", 7430, args)
	if err != nil {
		return err
	}
	defaultConfig, err := DefaultConfigPath()
	if err != nil {
		return err
	}
	originalGateway := c.gatewayOptions
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", gatewayDefault(originalGateway), "接入网关")
	c.ha = bindAuthHAFlags(f)
	f.IntConfigVar(&c.port, "port", "auth", "port", 7430, "Auth 监听端口")
	f.StringConfigVar(&c.host, "host", "auth", "host", "127.0.0.1", "监听 IP")
	f.StringConfigVar(&c.advertise, "advertise", "auth", "advertise", "", "网关可达的 Auth 地址")
	f.StringConfigVar(&c.config, "cluster-config", "auth", "credentials", filepath.Join(filepath.Dir(defaultConfig), "cluster", "auth.json"), "server init 生成的 auth.json")
	f.StringConfigVar(&c.authorityConfig, "authority-config", "auth", "authority_config", "", "提升后用于核对新代数的 Meta 配置")
	f.StringConfigVar(&c.state, "state", "auth", "state", "", "持久认证代数数据库；默认凭据目录/auth-PORT.db")
	f.StringConfigVar(&c.key, "mesh-key", "cluster", "mesh_key", "", "网关管理共享密钥")
	if err := info.Parse(f, args); err != nil {
		return err
	}
	if originalGateway.FromCLI {
		c.gatewayOptions.Gateway = originalGateway.Gateway
	}
	c.gatewayOptions.Gateway, err = clusterGatewayURL(c.gatewayOptions.Gateway)
	if err != nil {
		return err
	}
	if len(f.Args()) != 0 || c.port < 1 || c.port > 65535 {
		return errors.New("auth 需要有效 -port 且不接受位置参数")
	}
	return nil
}
func (c *authCommand) Run(...string) error {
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
func (c *authCommand) run(ctx context.Context) (result error) {
	cfg, err := cluster.LoadConfig(expandUser(c.config))
	if err != nil {
		return err
	}
	if c.authorityConfig != "" {
		authority, err := cluster.LoadConfig(expandUser(c.authorityConfig))
		if err != nil {
			return err
		}
		if authority.Role != "meta" || authority.ClusterID != cfg.ClusterID || authority.MetaNodeID != cfg.MetaNodeID {
			return errors.New("authority-config 必须属于同一集群的 Meta")
		}
		cfg.AuthEpoch, cfg.Incarnation = authority.AuthEpoch, authority.Incarnation
	}
	state := expandUser(c.state)
	if state == "" {
		state = filepath.Join(filepath.Dir(expandUser(c.config)), fmt.Sprintf("auth-%d.db", c.port))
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
	address, err := serviceAdvertise(listener.Addr(), c.advertise)
	if err != nil {
		return err
	}
	stop := registerGatewayService(ctx, c.gatewayOptions.Gateway, c.key, clustergateway.Registration{ID: "auth", Kind: "auth", Role: "leader", Endpoint: address, ClusterID: cfg.ClusterID, Epoch: cfg.AuthEpoch, Region: cfg.Region})
	defer stop()
	fmt.Fprintf(os.Stderr, "compactfs auth listen=%s gateway=%s epoch=%d\n", listener.Addr(), c.gatewayOptions.Gateway, cfg.AuthEpoch)
	return serveClusterListener(ctx, listener, auth)
}

// serveClusterListener owns all accepted connections, including WebSocket
// upgrades which net/http.Shutdown intentionally leaves open.
func serveClusterListener(ctx context.Context, raw net.Listener, handler http.Handler) error {
	listener := &gatewayListener{Listener: raw, conns: make(map[*gatewayConn]struct{})}
	defer listener.Close()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
	}
	stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if e := server.Shutdown(stop); e != nil {
		_ = server.Close()
		err = errors.Join(err, e)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
func serviceAdvertise(addr net.Addr, advertise string) (string, error) {
	if advertise != "" {
		return clusterGatewayURL(advertise)
	}
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return "", err
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return "", errors.New("wildcard listener requires --advertise")
	}
	return "http://" + addr.String(), nil
}
func clusterGatewayURL(address string) (string, error) {
	if !strings.Contains(address, "://") {
		address = "http://" + address
	}
	return clusterBaseURL(address, false)
}
func registerGatewayService(parent context.Context, gateway, key string, registration clustergateway.Registration) func() {
	if gateway == "" {
		return func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			call, stop := context.WithTimeout(ctx, 3*time.Second)
			_, err := clustergateway.Register(call, gateway, registration, key)
			stop()
			if err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "compactfs gateway registration retry service=%s: %v\n", registration.ID, err)
			}
			timer := time.NewTimer(3 * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}()
	return func() { cancel(); <-done }
}

// External Auth handles client/node identity lookups and every newly approved
// STS. Physical Meta replication identities remain local for recovery.
func (c *serverCommand) metaAuthentication(cfg cluster.Config) (cluster.Issuer, cluster.Authenticator, map[string]cluster.Identity, func() error, error) {
	if !c.externalAuth {
		authority, err := cfg.Authority()
		if err != nil {
			return nil, nil, nil, nil, err
		}
		issue := func(ctx context.Context, origin string, grant cluster.Grant) (cluster.Credentials, error) {
			if err := ctx.Err(); err != nil {
				return cluster.Credentials{}, err
			}
			identity, err := cfg.AuthorizeGrant(origin, grant)
			if err != nil {
				return cluster.Credentials{}, err
			}
			return authority.Issue(identity.Principal, grant)
		}
		return issue, nil, cfg.Identities, func() error { return nil }, nil
	}
	endpoint := c.authServer
	if endpoint == "" {
		endpoint = c.gatewayOptions.Gateway
	}
	if endpoint == "" {
		endpoint = DefaultGatewayURL
	}
	client, err := clusterauth.NewClient(clusterauth.ClientConfig{Endpoint: endpoint, RPC: cluster.RPCClientConfig{ClusterID: cfg.ClusterID, AccessKeyID: cfg.ReplicaAccessKeyID, SecretAccessKey: cfg.ReplicaSecretAccessKey}, Epoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	keys := make(map[string]cluster.Identity)
	for ak, id := range cfg.Identities {
		if identityHasRole(id, "meta") {
			keys[ak] = id
		}
	}
	return client.Issue, client.Lookup, keys, client.Close, nil
}

func gatewayDefault(o GlobalGatewayOptions) string {
	if o.Gateway != "" {
		return o.Gateway
	}
	return DefaultGatewayURL
}

func (c *serverCommand) registerMetaGateway(ctx context.Context, addr net.Addr, cfg cluster.Config) (func(), error) {
	if !c.gatewayOptions.Explicit && !c.externalAuth {
		return func() {}, nil
	}
	endpoint, err := serviceAdvertise(addr, c.advertise)
	if err != nil {
		return nil, err
	}
	id, role := cfg.ReplicaID, cfg.AuthorityRole
	if id == "" {
		id = cfg.NodeID
	}
	if role == "" {
		role = "leader"
	}
	return registerGatewayService(ctx, gatewayDefault(c.gatewayOptions), c.gatewayKey, clustergateway.Registration{ID: id, Kind: "meta", Endpoint: endpoint, ClusterID: cfg.ClusterID, Role: role, Epoch: cfg.AuthEpoch, Region: cfg.Region}), nil
}
func (c *serverCommand) registerNodeGateway(ctx context.Context, cfg cluster.Config, kind, endpoint string) func() {
	if !c.gatewayOptions.Explicit {
		return func() {}
	}
	return registerGatewayService(ctx, gatewayDefault(c.gatewayOptions), c.gatewayKey, clustergateway.Registration{ID: cfg.NodeID, Kind: kind, Endpoint: endpoint, ClusterID: cfg.ClusterID, Region: cfg.Region})
}

func applyGatewayToStorage(opts *mountOptions, gateway GlobalGatewayOptions, explicitServer bool) {
	if gateway.Gateway == "" || opts.remoteServer != "" && (!gateway.FromCLI || explicitServer) || opts.remoteCredentials == "" && !gateway.Explicit {
		return
	}
	opts.remoteServer = gateway.Gateway
	if opts.remoteCredentials == "" {
		if config, err := DefaultConfigPath(); err == nil {
			opts.remoteCredentials = filepath.Join(filepath.Dir(config), "cluster", "client.json")
		}
	}
}
