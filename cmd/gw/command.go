package gw

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// Command owns the cpfs gw command and its component lifetimes.
type Command struct {
	gatewayOptions                                         conf.GatewayOptions
	action, target, host, advertise, upstream, key, region string
	port                                                   int
	peers                                                  []string
	instancePath                                           string
}

func (*Command) Name() string { return "gw" }

func (*Command) Help() string {
	return "启动对等网关，或 join TARGET 将当前 -gw 接入目标网关集群"
}

func (c *Command) Init(args ...string) error {
	c.action = "serve"
	if len(args) > 0 && args[0] == "join" {
		c.action = "join"
		args = args[1:]
	}
	f, info, err := conf.ServiceFlagSet("gateway", 7420)
	if err != nil {
		return err
	}
	originalGateway := c.gatewayOptions
	f.StringConfigVar(&c.gatewayOptions.Gateway, "gw", "cluster", "gw", clusterruntime.GatewayDefault(originalGateway), "默认接入网关")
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
	c.gatewayOptions.Gateway, err = clusterruntime.GatewayURL(c.gatewayOptions.Gateway)
	if err != nil {
		return err
	}
	if c.port < 1 || c.port > 65535 {
		return errors.New("port 范围为 1..65535")
	}
	c.instancePath, err = conf.ServiceInstancePath("gateway", c.port)
	if err != nil {
		return err
	}
	if c.action == "join" {
		if len(f.Args()) != 1 {
			return errors.New("gw join 需要目标网关地址：cpfs gw join -gw 当前地址 目标地址")
		}
		c.target, err = clusterruntime.GatewayURL(f.Args()[0])
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("gw 不接受位置参数；加入网关使用 gw join")
	}
	return nil
}

func (c *Command) Run(...string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if c.action == "join" {
		call, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return clustergateway.Join(call, c.gatewayOptions.Gateway, c.target, c.key)
	}
	return c.run(ctx)
}

func (c *Command) run(ctx context.Context) error {
	listener, err := net.Listen("tcp", net.JoinHostPort(c.host, strconv.Itoa(c.port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	address, err := clusterruntime.Advertise(listener.Addr(), c.advertise)
	if err != nil {
		return err
	}
	gateway, err := clustergateway.New(clustergateway.Config{Advertise: address, Region: c.region, Upstream: c.upstream, Key: c.key, Peers: c.peers, OnPeers: func(peers []string) error { return conf.SaveGatewayPeers(c.instancePath, peers) }})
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
	return clusterruntime.ServeListener(life, listener, gateway)
}
