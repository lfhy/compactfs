package blk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/export/blk"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the blk CLI configuration and execution lifecycle.
type Command struct {
	gatewayOptions                                    conf.GatewayOptions
	action                                            string
	storage                                           *storage.Profile
	name, unix, tcp, sizeText, maxRequestText, device string
	concurrency, maxConnections, connections          int
	readOnly, json                                    bool
	timeout                                           time.Duration
}

func (*Command) Name() string { return "blk" }
func (*Command) Help() string {
	return "块存储：serve（默认）、attach、detach、info、list；无需 FUSE 挂载"
}

func (c *Command) Init(args ...string) error {
	c.action = "serve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		c.action = strings.ToLower(args[0])
		args = args[1:]
	}
	switch c.action {
	case "serve", "attach", "detach", "info", "list":
	default:
		return fmt.Errorf("未知 blk 子命令 %q，可用 serve、attach、detach、info、list", c.action)
	}
	config, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	var flags *lfhflag.FlagSet
	if c.action == "serve" {
		c.storage, flags, err = storage.Flags("compactfs blk", true)
		if err != nil {
			return err
		}
		flags.StringConfigVar(&c.sizeText, "size", "block", "size", "0", "卷逻辑容量；0 保留现有大小，新卷默认 100GiB（稀疏分配）")
		flags.StringConfigVar(&c.device, "device", "block", "device", "", "自动挂接空闲 NBD，发布设备别名，例如 /dev/cpblk01（需要 root）")
		flags.BoolConfigVar(&c.readOnly, "read-only", "block", "read_only", false, "只读导出现有块卷")
		flags.IntConfigVar(&c.concurrency, "io-workers", "block", "io_workers", 32, "NBD 最大并行请求数，所有连接共享")
		flags.IntConfigVar(&c.maxConnections, "max-connections", "block", "max_connections", 128, "NBD 最大客户端连接数")
		flags.StringConfigVar(&c.maxRequestText, "max-request", "block", "max_request", "32MiB", "NBD 最大 READ/WRITE 请求，512B 到 32MiB 的二次幂")
	} else {
		flags = lfhflag.NewFlagSet("compactfs blk "+c.action, lfhflag.ContinueOnError)
		flags.ConfigFile(config).Name("config").Alias("c")
	}
	if c.action != "detach" {
		flags.StringConfigVar(&c.unix, "unix", "block", "unix", filepath.Join(filepath.Dir(config), "blk", "nbd.sock"), "NBD Unix socket；serve 时留空可禁用")
		flags.StringConfigVar(&c.tcp, "tcp", "block", "tcp", "", "NBD TCP 地址，例如 127.0.0.1:10809；客户端指定后优先使用 TCP")
		flags.StringConfigVar(&c.name, "name", "block", "name", "disk0", "块卷 / NBD export 名称")
	}
	if c.action == "attach" || c.action == "serve" {
		flags.IntVar(&c.connections, "connections", 4, "同一 export 的并行 NBD 连接数，1 到 16")
		flags.DurationVar(&c.timeout, "timeout", 120*time.Second, "内核 NBD 请求超时")
	}
	if c.action == "info" || c.action == "list" {
		flags.BoolVar(&c.json, "json", false, "以 JSON 输出")
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if c.action == "attach" || c.action == "detach" {
		if len(flags.Args()) != 1 {
			return fmt.Errorf("blk %s 需要一个 /dev/nbdN 设备路径", c.action)
		}
		c.device = flags.Args()[0]
	} else if len(flags.Args()) != 0 {
		return errors.New("blk 不接受额外位置参数；用 --name 选择卷")
	}
	c.unix = conf.ExpandUser(c.unix)
	if c.action == "serve" {
		c.device = conf.ExpandUser(c.device)
		if c.device != "" && (!filepath.IsAbs(c.device) || filepath.Dir(filepath.Clean(c.device)) != "/dev") {
			return errors.New("device 必须是 /dev 下的设备路径，例如 /dev/cpblk01")
		}
		c.storage.ApplyGateway(c.gatewayOptions, conf.OptionPresent(flags, args, "server"))
		if err := c.storage.Validate(); err != nil {
			return err
		}
		size, err := conf.ParseBytes(c.sizeText)
		if err != nil || size%512 != 0 {
			return errors.New("size 必须为 512 字节的整数倍；0 自动选择大小")
		}
		chunkSize, err := c.storage.ChunkSize()
		if err != nil || chunkSize < 512 || chunkSize%512 != 0 {
			return errors.New("块卷 chunk-size 必须是至少 512 字节的整数倍")
		}
		max, err := conf.ParseBytes(c.maxRequestText)
		if err != nil || max < 512 || max > 32<<20 || max&(max-1) != 0 {
			return errors.New("max-request 必须是 512B 到 32MiB 的二次幂")
		}
		if c.concurrency < 1 || c.concurrency > 1024 || c.maxConnections < 1 {
			return errors.New("io-workers 必须在 1 到 1024 之间，max-connections 必须为正数")
		}
	}
	if c.action != "detach" && c.unix == "" && c.tcp == "" {
		return errors.New("至少指定 --unix 或 --tcp")
	}
	if (c.action == "attach" || c.action == "serve") && (c.connections < 1 || c.connections > 16 || c.timeout < time.Second) {
		return errors.New("connections 必须在 1 到 16 之间，timeout 至少 1 秒")
	}
	return nil
}

func (c *Command) endpoint() (string, string) {
	if c.tcp != "" {
		return "tcp", c.tcp
	}
	return "unix", c.unix
}

func (c *Command) Run(args ...string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	switch c.action {
	case "serve":
		return c.serve(ctx)
	case "attach":
		network, address := c.endpoint()
		fmt.Fprintf(os.Stderr, "compactfs NBD attach %s export=%s (foreground; detach with compactfs blk detach %s)\n", c.device, c.name, c.device)
		return blk.Attach(ctx, blk.AttachConfig{Network: network, Address: address, Export: c.name, Device: c.device, Connections: c.connections, Timeout: c.timeout})
	case "detach":
		return blk.Detach(c.device)
	case "list":
		network, address := c.endpoint()
		names, err := blk.List(ctx, network, address)
		if err != nil {
			return err
		}
		if c.json {
			return json.NewEncoder(os.Stdout).Encode(names)
		}
		for _, name := range names {
			fmt.Println(name)
		}
		return nil
	case "info":
		network, address := c.endpoint()
		client, err := blk.Dial(ctx, network, address, c.name)
		if err != nil {
			return err
		}
		defer client.Close()
		info := client.Info()
		if c.json {
			return json.NewEncoder(os.Stdout).Encode(info)
		}
		fmt.Printf("name: %s\nsize: %s (%d bytes)\nread-only: %t\nFLUSH/FUA/TRIM/multi-conn: %t/%t/%t/%t\nmaximum request: %s\n", info.Name, conf.FormatBytes(info.Size), info.Size, info.Flags&blk.FlagReadOnly != 0, info.Flags&blk.FlagFlush != 0, info.Flags&blk.FlagFUA != 0, info.Flags&blk.FlagTrim != 0, info.Flags&blk.FlagMultiConn != 0, conf.FormatBytes(int64(info.MaximumBlock)))
		return nil
	}
	return errors.New("blk command not initialized")
}

func (c *Command) serve(ctx context.Context) (result error) {
	if c.storage == nil {
		return errors.New("blk storage options not initialized")
	}
	storage, err := storage.OpenExport(c.storage)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, storage.Close()) }()
	size, _ := conf.ParseBytes(c.sizeText)
	volume, err := blk.Open(ctx, blk.VolumeConfig{FileSystem: storage.FileSystem, Name: c.name, Size: size, ReadOnly: c.readOnly, SyncBackend: c.storage.Settings().SyncMode == "backend"})
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		result = errors.Join(result, volume.Close(flush))
	}()
	maximum, _ := conf.ParseBytes(c.maxRequestText)
	server, err := blk.NewServer(blk.Config{Exports: []blk.Export{{Name: c.name, Device: volume}}, Concurrency: c.concurrency, MaxRequest: uint32(maximum), MaxConnections: c.maxConnections})
	if err != nil {
		return err
	}
	var listeners []net.Listener
	defer func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}()
	if c.unix != "" {
		ln, err := listenBlockUnix(c.unix)
		if err != nil {
			return err
		}
		listeners = append(listeners, ln)
	}
	if c.tcp != "" {
		ln, err := net.Listen("tcp", c.tcp)
		if err != nil {
			return err
		}
		listeners = append(listeners, ln)
	}
	statePath := filepath.Dir(c.storage.MetadataPath())
	if err := storage.FileSystem.StartDiagnostics(statePath); err != nil {
		return err
	}
	for _, ln := range listeners {
		fmt.Fprintf(os.Stderr, "compactfs blk export=%s size=%s codec=%s sync=%s listening=%s:%s diagnostics=%s\n", c.name, conf.FormatBytes(volume.Size()), storage.Description, c.storage.Settings().SyncMode, ln.Addr().Network(), ln.Addr(), statePath)
	}
	if c.device == "" {
		err = server.Serve(ctx, listeners...)
	} else {
		err = c.serveWithDevice(ctx, server, listeners, volume.Size())
	}
	stats, _ := json.Marshal(server.Stats())
	fmt.Fprintf(os.Stderr, "compactfs blk stopped %s\n", stats)
	return err
}

func (c *Command) serveWithDevice(ctx context.Context, server *blk.Server, listeners []net.Listener, size int64) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- server.Serve(ctx, listeners...) }()
	// Prefer the private local Unix listener over TCP when both are enabled.
	network, address := c.endpoint()
	if c.unix != "" {
		network, address = "unix", c.unix
	} else {
		address = listeners[0].Addr().String()
	}
	device, err := startBlockDevice(ctx, blk.AttachConfig{Network: network, Address: address, Export: c.name, Device: c.device, Connections: c.connections, Timeout: c.timeout}, size)
	if err != nil {
		cancel()
		return errors.Join(err, <-served)
	}
	defer device.Close()
	fmt.Fprintf(os.Stderr, "compactfs blk device=%s backing=%s connections=%d ready\n", device.path, device.backing, c.connections)
	select {
	case err := <-served:
		return err
	case <-device.done:
		cancel()
		return errors.Join(device.err, <-served)
	}
}

func listenBlockUnix(path string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if st, err := os.Lstat(path); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("NBD socket path already exists and is not a socket")
		}
		conn, dialErr := net.DialTimeout("unix", path, 150*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return nil, errors.New("NBD socket is already serving")
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) && !errors.Is(dialErr, os.ErrNotExist) {
			return nil, dialErr
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}
