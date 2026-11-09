// Package cmd implements the compactfs command-line entry point.
package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/codec/worker"
	"github.com/lfhy/compactfs/export/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
	lfhflag "github.com/lfhy/flag"
	fpgagzip "github.com/lfhy/fpga-gzip"
)

// Main runs the compactfs CLI and returns an error suitable for printing by the
// root main package. The command parser is github.com/lfhy/flag so config file,
// environment and command-line values follow one consistent precedence rule.
func Main(args []string) error {
	gatewayOptions, remaining, err := prepareGlobalGateway(args)
	if err != nil {
		return err
	}
	args = remaining
	root := lfhflag.NewFlagSet("compactfs", lfhflag.ContinueOnError)
	root.String("gw", DefaultGatewayURL, "接入网关地址，可在命令前后指定；配置为 cluster.gw")
	root.RegisterCommand(&mountCommand{gatewayOptions: gatewayOptions})
	root.RegisterCommand(&setupCommand{})
	root.RegisterCommand(&serviceCommand{})
	root.RegisterCommand(&unmountCommand{})
	root.RegisterCommand(&arrayCommand{})
	root.RegisterCommand(&historyCommand{})
	root.RegisterCommand(&blkCommand{gatewayOptions: gatewayOptions})
	root.RegisterCommand(&workerCommand{})
	root.RegisterCommand(&serverCommand{gatewayOptions: gatewayOptions})
	root.RegisterCommand(&gwCommand{gatewayOptions: gatewayOptions})
	root.RegisterCommand(&authCommand{gatewayOptions: gatewayOptions})
	root.RegisterCommand(&quotaCommand{})
	root.RegisterCommand(&formatCommand{})
	root.RegisterCommand(&metadataCommand{name: "backup"})
	root.RegisterCommand(&metadataCommand{name: "compact"})
	root.RegisterCommand(&metadataCommand{name: "rebuild"})
	root.RegisterCommand(&metadataTransferCommand{})
	root.RegisterCommand(&configCommand{})
	root.RegisterCommand(&statCommand{})
	root.RegisterCommand(&logCommand{})
	root.RegisterCommand(&syncCommand{})
	root.AliasCmd("quota", "usage")
	root.AliasCmd("quota", "stats")
	root.AliasCmd("config", "cfg")
	root.AliasCmd("setup", "new")
	root.AliasCmd("setup", "mkfs")
	root.AliasCmd("umount", "unmount")
	if err := root.Run(args...); errors.Is(err, lfhflag.ErrHelp) {
		return nil
	} else {
		return err
	}
}

// mountCommand starts the public FUSE daemon. Keeping construction here makes
// the command useful for benchmarks and small deployments while the fs package
// remains the reusable library API.
type mountCommand struct {
	gatewayOptions GlobalGatewayOptions
	opts           *mountOptions
	args           []string
	autoMount      bool
	bootEntry      *autoMountEntry
	configPath     string
}

type mountOptions struct {
	namespaceID          string // server-owned storage scope; never a client selector
	allowRemote          bool
	remoteServer         string
	remoteDataRoute      string
	remoteCredentials    string
	injectBackend        backend.Backend
	chunkAdmission       func(context.Context) (func(), error)
	injectMetadata       meta.Engine
	injectMetadataLocked bool // outer owner holds metadata lock through runtime.Close

	backendOptions
	metadataSelection
	fuseConfig
	metadataPath          string
	cacheRoot             string
	cacheBytesText        string
	writebackEnabled      bool
	writebackBytesText    string
	syncMode              string
	codecName             string
	zstdLevel             int
	gzipLevel             int
	chunkSizeText         string
	chunkingMode          string
	chunkMinText          string
	chunkAvgText          string
	chunkMaxText          string
	directoryPageSize     int
	metadataBackup        bool
	backupInterval        time.Duration
	backupTimeout         time.Duration
	backupRetention       int
	backupPrefix          string
	historyEnabled        bool
	historyVersions       int
	historyAge            time.Duration
	historyBytesText      string
	historyMode           string
	historyJournalBytes   string
	historyJournalCodec   string
	newVolume             bool
	workers               int
	writeQueue            int
	readCacheText         string
	readWorkers           int
	readRawRefill         bool
	readAhead             int
	chunkAttempts         int
	retryBackoff          time.Duration
	quotaText             string
	fpgaUserDevice        string
	fpgaH2CDevice         string
	fpgaC2HDevice         string
	fpgaCores             int
	fpgaOpenGuard         func() error
	workerMode            string
	workerSocket          string
	workerBinary          string
	workerProcs           int
	workerConcurrency     int
	workerTimeout         time.Duration
	workerMaxChunk        string
	prediction            predictionOptions
	mountpoint            string
	requireNewVolume      bool
	requireExistingVolume bool
	daemon                bool
	foreground            bool
	daemonLog             string
	startupTimeout        time.Duration
}

func (c *mountCommand) Name() string { return "mount" }

func (c *mountCommand) Help() string {
	return "启动 compactfs FUSE 挂载（默认读取 ~/.compactfs/config.toml）"
}

func (c *mountCommand) Init(args ...string) error {
	opts, flags, err := storageFlags("compactfs mount", false)
	if err != nil {
		return err
	}
	flags.StringConfigVar(&opts.mountpoint, "mountpoint", "fuse", "mountpoint", "", "挂载点；也可使用位置参数覆盖")
	flags.BoolConfigVar(&opts.daemon, "daemon", "daemon", "enabled", configArg(args) != "", "后台挂载；显式 -c 时默认开启")
	flags.BoolVar(&opts.foreground, "foreground", false, "保持前台，供调试或 systemd 使用")
	flags.BoolVar(&c.autoMount, "auto-mount", false, "挂载成功后向当前用户 crontab 添加 @reboot；需已保存配置")
	flags.StringConfigVar(&opts.daemonLog, "daemon-log", "daemon", "log_file", "", "后台进程日志路径")
	flags.DurationConfigVar(&opts.startupTimeout, "startup-timeout", "daemon", "startup_timeout", 60*time.Second, "等待后台实际挂载成功的时间上限")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) > 1 {
		return errors.New("mount 只接受一个挂载点")
	}
	if len(flags.Args()) == 1 {
		opts.mountpoint = flags.Args()[0]
	}
	if opts.mountpoint == "" {
		return errors.New("mount 需要挂载点：位置参数、--mountpoint 或 fuse.mountpoint")
	}
	opts.mountpoint, err = filepath.Abs(expandUser(opts.mountpoint))
	if err != nil {
		return err
	}
	if opts.startupTimeout <= 0 {
		return errors.New("startup-timeout 必须大于 0")
	}
	if _, err := opts.fuseConfig.options(); err != nil {
		return err
	}
	applyGatewayToStorage(opts, c.gatewayOptions, cliOptionPresent(args, "server"))
	if err := validateStorageOptions(opts); err != nil {
		return err
	}
	c.opts = opts
	c.args = append([]string(nil), args...)
	if c.gatewayOptions.Gateway != "" && opts.remoteServer == c.gatewayOptions.Gateway {
		c.args = mountOverrides(c.args, "--gw="+c.gatewayOptions.Gateway)
	}
	c.bootEntry = nil
	if c.autoMount {
		c.configPath = flags.GetConfig().GetConfigPath()
		if c.configPath == "" {
			c.configPath, err = DefaultConfigPath()
			if err != nil {
				return err
			}
		}
		c.bootEntry, err = prepareAutoMount(c.configPath, c.args)
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *mountCommand) Run(args ...string) error {
	if c.opts == nil {
		return errors.New("mount 参数未初始化")
	}
	opts := c.opts
	if opts.daemon && !opts.foreground {
		if err := c.startDaemon(); err != nil {
			return err
		}
		if c.bootEntry != nil {
			if err := updateAutoMount(c.configPath, c.bootEntry, os.Stdout); err != nil {
				return fmt.Errorf("当前挂载已启动，但注册开机挂载失败: %w", err)
			}
		}
		return nil
	}
	ready, err := takeMountReadyFile()
	if err != nil {
		return err
	}
	if ready != nil {
		defer ready.Close()
	}
	if err := os.MkdirAll(opts.mountpoint, 0o755); err != nil {
		return fmt.Errorf("create mountpoint: %w", err)
	}
	storage, err := openExportStorage(opts)
	if err != nil {
		return err
	}
	defer storage.Close()
	filesystem := storage.FileSystem
	fuseOptions, err := opts.fuseConfig.options()
	if err != nil {
		return err
	}
	server, err := fuse.Mount(filesystem, opts.mountpoint, fuseOptions)
	if err != nil {
		return fmt.Errorf("mount %s: %w", opts.mountpoint, err)
	}
	backendDescription := opts.backendOptions.description()
	if filesystem.IsRemote() {
		backendDescription = opts.remoteServer
	}
	fmt.Fprintf(os.Stderr, "compactfs mounted %s (codec=%s, backend=%s)\n", opts.mountpoint, storage.Description, backendDescription)
	if c.bootEntry != nil {
		if err := updateAutoMount(c.configPath, c.bootEntry, os.Stdout); err != nil {
			_ = server.Unmount()
			server.Wait()
			return err
		}
	}
	waitDone := make(chan struct{})
	go func() {
		server.Wait()
		close(waitDone)
	}()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	if err := signalMountReady(ready); err != nil {
		_ = server.Unmount()
		server.Wait()
		return err
	}
	select {
	case <-signals:
		_ = server.Unmount()
	case <-waitDone:
	}
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		return errors.New("等待 FUSE 卸载超时")
	}
	return storage.Close()
}

func mountCodec(opts *mountOptions) (codec.Codec, func() error, error) {
	// Raw chunks need neither prediction nor a codec RPC. Historical compressed
	// refs are still read by the chunk store's built-in gzip/LZ4/zstd decoders.
	name := strings.ToLower(strings.TrimSpace(opts.codecName))
	if name == "none" || name == "raw" {
		return localCodec(opts)
	}
	if opts.workerMode == "local" {
		return localCodec(opts)
	}
	noop := func() error { return nil }
	if name == "" {
		name = "gzip"
	}
	if name == "fpga" {
		name = "fpga-gzip"
	}
	if name != "gzip" && name != "lz4" && name != "zstd" && name != "minlz" && name != "fpga-gzip" && name != "fpga-lz4" && name != "fpga-zstd" && name != "fpga-minlz" && name != "fpga-auto" && name != "fpga-raw" {
		return nil, noop, fmt.Errorf("不支持的 codec %q", opts.codecName)
	}
	maximum, err := ParseBytes(opts.workerMaxChunk)
	if err != nil || maximum <= 0 || maximum > 1<<30 {
		return nil, noop, errors.New("worker-max-chunk 必须在 1 byte 和 1 GiB 之间")
	}
	chunkSize, err := ParseBytes(opts.chunkSizeText)
	if err != nil || chunkSize <= 0 || chunkSize > maximum {
		return nil, noop, errors.New("chunk-size 必须为正数且不超过 worker-max-chunk")
	}
	var process *worker.Process
	socket := opts.workerSocket
	if opts.workerMode == "external" && socket == "" {
		return nil, noop, errors.New("external worker 需要 --worker-socket")
	}
	if socket == "" {
		arguments := []string{"--max-procs", strconv.Itoa(opts.workerProcs), "--concurrency", strconv.Itoa(opts.workerConcurrency),
			"--timeout", opts.workerTimeout.String(), "--max-chunk", opts.workerMaxChunk,
			"--gzip-level", strconv.Itoa(opts.gzipLevel), "--zstd-level", strconv.Itoa(opts.zstdLevel),
			"--fpga-user-device", opts.fpgaUserDevice, "--fpga-h2c-device", opts.fpgaH2CDevice, "--fpga-c2h-device", opts.fpgaC2HDevice}
		arguments = append(arguments, "--fpga-cores", strconv.Itoa(opts.fpgaCores))
		process, err = worker.StartProcess(worker.ProcessOptions{Binary: opts.workerBinary, Log: os.Stderr,
			Args: arguments, Config: opts.prediction.configuration()})
		if err != nil {
			return nil, noop, err
		}
		socket = process.Socket
	}
	client := worker.NewClient(socket, opts.workerTimeout)
	closeWorker := func() error {
		_ = client.Close()
		if process != nil {
			return process.Close()
		}
		return nil
	}
	startup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := client.Connect(startup)
	if err == nil {
		available := false
		for _, supported := range info.Codecs {
			if supported == name {
				available = true
				break
			}
		}
		if !available || chunkSize > info.MaxChunkBytes {
			err = errors.New("worker 不支持所选 codec 或 chunk 大小")
		}
	}
	if err != nil {
		_ = closeWorker()
		return nil, noop, err
	}
	return client.Codec(name), closeWorker, nil
}

func localCodec(opts *mountOptions) (codec.Codec, func() error, error) {
	switch strings.ToLower(strings.TrimSpace(opts.codecName)) {
	case "none", "raw":
		return codec.Raw{}, func() error { return nil }, nil
	case "zstd":
		value, err := codec.NewZstd(opts.zstdLevel)
		return value, func() error { return nil }, err
	case "lz4":
		return codec.LZ4{}, func() error { return nil }, nil
	case "minlz":
		return &codec.MinLZ{}, func() error { return nil }, nil
	case "gzip", "":
		value, err := codec.NewGzip(opts.gzipLevel)
		return value, func() error { return nil }, err
	case "fpga", "fpga-gzip":
		return localFPGACodec(opts)
	case "fpga-lz4", "fpga-zstd", "fpga-minlz", "fpga-auto", "fpga-raw":
		return localMultiFPGACodec(opts)
	default:
		return nil, func() error { return nil }, fmt.Errorf("不支持的 codec %q，可用 none、raw、gzip、lz4、zstd、minlz、fpga、fpga-lz4、fpga-zstd、fpga-minlz 或 fpga-auto", opts.codecName)
	}
}

func localMultiFPGACodec(opts *mountOptions) (codec.Codec, func() error, error) {
	noop := func() error { return nil }
	count := opts.fpgaCores
	if count == 0 {
		count = 1
	}
	if count < 1 || count > 4 {
		return nil, noop, errors.New("fpga-cores 必须在 1 到 4 之间")
	}
	if count > 1 && (!strings.HasSuffix(opts.fpgaH2CDevice, "_0") || !strings.HasSuffix(opts.fpgaC2HDevice, "_0")) {
		return nil, noop, errors.New("多核 FPGA 需要 channel 0 的路径")
	}
	gzipCodec, err := codec.NewGzip(opts.gzipLevel)
	if err != nil {
		return nil, noop, err
	}
	zstdCodec, err := codec.NewZstd(opts.zstdLevel)
	if err != nil {
		return nil, noop, err
	}
	options := fpgagzip.DefaultOptions()
	options.RingSlots, options.H2CSlotBytes = 4, 1<<20
	value, err := codec.NewMultiFPGA(codec.MultiFPGAOptions{
		Algorithm:  strings.TrimPrefix(strings.ToLower(opts.codecName), "fpga-"),
		UserDevice: opts.fpgaUserDevice, Cores: count, BeforeOpen: opts.fpgaOpenGuard, Options: options,
		CPU: map[string]codec.Codec{"gzip": gzipCodec, "lz4": codec.LZ4{}, "zstd": zstdCodec, "minlz": &codec.MinLZ{}, "raw": codec.Raw{}},
		OpenHardware: func(core int) (fpgagzip.Hardware, error) {
			paths := fpgagzip.DevicePaths{User: opts.fpgaUserDevice, H2C: opts.fpgaH2CDevice, C2H: opts.fpgaC2HDevice}
			if count > 1 {
				paths.H2C = strings.TrimSuffix(paths.H2C, "_0") + "_" + strconv.Itoa(core)
				paths.C2H = strings.TrimSuffix(paths.C2H, "_0") + "_" + strconv.Itoa(core)
			}
			hw, err := fpgagzip.Open(paths)
			if err != nil {
				return nil, err
			}
			if core > 0 {
				selector, ok := any(hw).(registerBankSelector)
				if !ok {
					hw.Close()
					return nil, errors.New("SDK does not support independent control banks")
				}
				if err := selector.SetRegisterBase(uint32(core) * 0x1000); err != nil {
					hw.Close()
					return nil, err
				}
			}
			return hw, nil
		},
	})
	return value, noop, err
}

type registerBankSelector interface{ SetRegisterBase(uint32) error }

func localFPGACodec(opts *mountOptions) (codec.Codec, func() error, error) {
	if codec.MultiAlgorithmSDKAvailable {
		updated := *opts
		updated.codecName = "fpga-gzip"
		return localMultiFPGACodec(&updated)
	}
	noop := func() error { return nil }
	count := opts.fpgaCores
	if count == 0 {
		count = 1
	}
	if count < 1 || count > 4 {
		return nil, noop, errors.New("fpga-cores 必须在 1 到 4 之间")
	}
	if count > 1 {
		if _, ok := any((*fpgagzip.Device)(nil)).(registerBankSelector); !ok {
			return nil, noop, errors.New("多核 FPGA 需要支持 SetRegisterBase 的新版 fpga-gzip SDK；当前 v0.0.2 仅支持单核")
		}
		if !strings.HasSuffix(opts.fpgaH2CDevice, "_0") || !strings.HasSuffix(opts.fpgaC2HDevice, "_0") {
			return nil, noop, errors.New("多核 FPGA 需要 channel 0 的 H2C/C2H 路径")
		}
	}
	cores := make([]*codec.FPGA, 0, count)
	for core := 0; core < count; core++ {
		core := core
		paths := fpgagzip.DevicePaths{
			User: opts.fpgaUserDevice,
			H2C:  opts.fpgaH2CDevice,
			C2H:  opts.fpgaC2HDevice,
		}
		if count > 1 {
			paths.H2C = strings.TrimSuffix(paths.H2C, "_0") + "_" + strconv.Itoa(core)
			paths.C2H = strings.TrimSuffix(paths.C2H, "_0") + "_" + strconv.Itoa(core)
		}
		options := fpgagzip.DefaultOptions()
		// Compactfs submits bounded chunks instead of long file streams. Four
		// 1 MiB slots cover the default chunk without allocating the SDK's
		// default 32 MiB H2C ring for every transaction. Keep packet framing.
		options.RingSlots = 4
		options.H2CSlotBytes = 1 << 20
		// Match the validated shell's packet size; the SDK preserves the
		// caller's GOMAXPROCS setting.
		options.C2HRequestBytes = 32 << 10
		cores = append(cores, &codec.FPGA{
			OpenHardware: func() (fpgagzip.Hardware, error) {
				if opts.fpgaOpenGuard != nil {
					if err := opts.fpgaOpenGuard(); err != nil {
						return nil, err
					}
				}
				hw, err := fpgagzip.Open(paths)
				if err != nil {
					return nil, err
				}
				if count > 1 {
					if err = any(hw).(registerBankSelector).SetRegisterBase(uint32(core) * 0x1000); err != nil {
						hw.Close()
						return nil, err
					}
				}
				return hw, nil
			},
			Options: options,
		})
	}
	if count == 1 {
		return cores[0], noop, nil
	}
	group, err := codec.NewFPGAGroup(cores...)
	return group, noop, err
}

// DefaultConfigPath is the zero-configuration config location used by every
// command. It follows the current user's home directory and does not depend
// on the process working directory.
func DefaultConfigPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("find user home: %w", err)
	}
	return filepath.Join(home, ".compactfs", "config.toml"), nil
}

func defaultStoragePaths() (backendRoot, metadataPath, cacheRoot string, err error) {
	configPath, err := DefaultConfigPath()
	if err != nil {
		return "", "", "", err
	}
	root := filepath.Dir(configPath)
	return filepath.Join(root, "backend"), filepath.Join(root, "metadata.db"), filepath.Join(root, "cache"), nil
}

type quotaCommand struct {
	action string
	args   []string
	show   *showOptions
	set    *setOptions
}

func (c *quotaCommand) Name() string { return "quota" }

func (c *quotaCommand) Help() string {
	return "查看压缩比和用量，或设置 FUSE 的逻辑容量上限（show、ratio、set）"
}

func (c *quotaCommand) Init(args ...string) error {
	c.action = "show"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		c.action = strings.ToLower(args[0])
		args = args[1:]
	}
	switch c.action {
	case "show", "ratio":
		opts := &showOptions{}
		defaultConfig, err := DefaultConfigPath()
		if err != nil {
			return err
		}
		defaultBackend, defaultMetadata, defaultCache, err := defaultStoragePaths()
		if err != nil {
			return err
		}
		flags := lfhflag.NewFlagSet("compactfs quota "+c.action, lfhflag.ContinueOnError)
		flags.ConfigFile(defaultConfig).Name("config").Alias("c")
		opts.backendOptions.flags(flags, "storage", defaultBackend)
		flags.StringConfigVar(&opts.metadataPath, "metadata", "storage", "metadata", defaultMetadata, "元数据路径：bbolt 文件或 Pebble 目录")
		opts.metadataSelection.flags(flags, "storage")
		flags.StringConfigVar(&opts.cacheRoot, "cache", "storage", "cache", defaultCache, "可选 SSD cache 目录")
		flags.StringConfigVar(&opts.limitText, "limit", "fuse", "quota_bytes", "0", "quota 上限，支持 KiB/MiB/GiB；0 表示不限")
		flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if err := opts.backendOptions.validate(); err != nil {
			return err
		}
		opts.metadataPath = expandUser(opts.metadataPath)
		if _, err := opts.metadataSelection.options(opts.metadataPath); err != nil {
			return err
		}
		opts.cacheRoot = expandUser(opts.cacheRoot)
		c.show = opts
	case "set":
		opts := &setOptions{}
		configPath := configArg(args)
		if configPath == "" {
			var err error
			configPath, err = DefaultConfigPath()
			if err != nil {
				return err
			}
		} else {
			configPath = expandUser(configPath)
		}
		if err := ensureConfigFile(configPath); err != nil {
			return err
		}
		flags := lfhflag.NewFlagSet("compactfs quota set", lfhflag.ContinueOnError)
		flags.ConfigFile(configPath).Name("config").Alias("c")
		flags.StringConfigVar(&opts.limitText, "limit", "fuse", "quota_bytes", "", "quota 上限，支持 KiB/MiB/GiB；0 表示不限")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if strings.TrimSpace(opts.limitText) == "" {
			return errors.New("quota set 需要 --limit，例如 --limit 100GiB；清除上限请使用 --limit 0")
		}
		opts.configPath = flags.GetConfig().GetConfigPath()
		if opts.configPath == "" {
			opts.configPath = configPath
		}
		c.set = opts
	default:
		return fmt.Errorf("未知 quota 子命令 %q，可用 show、ratio、set", c.action)
	}
	c.args = args
	return nil
}

func (c *quotaCommand) Run(args ...string) error {
	switch c.action {
	case "show":
		return c.runShow(false)
	case "ratio":
		return c.runShow(true)
	case "set":
		return c.runSet()
	default:
		return fmt.Errorf("未知 quota 子命令 %q", c.action)
	}
}

type showOptions struct {
	backendOptions
	metadataSelection
	metadataPath string
	cacheRoot    string
	limitText    string
	json         bool
}

type setOptions struct {
	configPath string
	limitText  string
}

func (c *quotaCommand) runShow(ratioOnly bool) error {
	opts := c.show
	if opts == nil {
		return errors.New("quota show 参数未初始化")
	}
	limit, err := ParseBytes(opts.limitText)
	if err != nil {
		return fmt.Errorf("解析 quota 上限: %w", err)
	}
	ctx := context.Background()
	objects, err := opts.backendOptions.open(ctx)
	if err != nil {
		return err
	}
	var namespace *meta.Namespace
	var engine meta.Engine
	if opts.metadataPath != "" {
		unlock, err := lockStorageState(opts.metadataPath)
		if err != nil {
			return err
		}
		defer unlock()
		selection, err := opts.metadataSelection.options(opts.metadataPath)
		if err != nil {
			return err
		}
		engine, err = meta.Open(selection)
		if err != nil {
			return err
		}
		defer engine.Close()
		namespace, err = meta.OpenNamespace(ctx, engine)
		if err != nil {
			return err
		}
	}
	report, err := quota.Analyze(ctx, namespace, objects, opts.cacheRoot, limit)
	if err != nil {
		return err
	}
	if opts.json {
		if ratioOnly {
			return json.NewEncoder(os.Stdout).Encode(struct {
				CompressionRatio   float64 `json:"compression_ratio"`
				PhysicalSavingsPct float64 `json:"physical_savings_percent"`
			}{report.CompressionRatio, report.PhysicalSavingsPct})
		}
		return json.NewEncoder(os.Stdout).Encode(report)
	}
	if ratioOnly {
		if report.UniqueStoredBytes == 0 {
			fmt.Println("压缩比: N/A（没有已引用 chunk）")
			return nil
		}
		fmt.Printf("压缩比: %.2fx\n节省: %.2f%%\n", report.CompressionRatio, report.PhysicalSavingsPct)
		return nil
	}
	printReport(report)
	return nil
}

func (c *quotaCommand) runSet() error {
	limit, err := ParseBytes(c.set.limitText)
	if err != nil {
		return fmt.Errorf("解析 quota 上限: %w", err)
	}
	if err := ensureConfigFile(c.set.configPath); err != nil {
		return err
	}
	flags := lfhflag.NewFlagSet("compactfs quota set", lfhflag.ContinueOnError)
	flags.ConfigFile(c.set.configPath).Name("config").Alias("c")
	config := flags.GetConfig()
	config.WriteToConfig("fuse", "quota_bytes", limit)
	if limit == 0 {
		fmt.Printf("已清除 FUSE quota 上限: %s\n", c.set.configPath)
	} else {
		fmt.Printf("已设置 FUSE quota 上限: %s (%s)\n", formatBytes(limit), c.set.configPath)
	}
	return nil
}

func printReport(report quota.Report) {
	fmt.Printf("逻辑用量: %s\n", formatBytes(report.LogicalBytes))
	fmt.Printf("唯一原始数据: %s\n", formatBytes(report.UniqueRawBytes))
	fmt.Printf("唯一存储数据: %s\n", formatBytes(report.UniqueStoredBytes))
	fmt.Printf("backend chunk 用量: %s (%d objects)\n", formatBytes(report.BackendBytes), report.BackendObjects)
	fmt.Printf("cache 用量: %s (%d files)\n", formatBytes(report.CacheBytes), report.CacheFiles)
	fmt.Printf("文件: %d，目录: %d，引用 chunk: %d，去重 chunk: %d\n", report.Files, report.Directories, report.ReferencedChunks, report.UniqueChunks)
	if report.UniqueStoredBytes == 0 {
		fmt.Println("压缩比: N/A")
	} else {
		fmt.Printf("压缩比: %.2fx，节省: %.2f%%\n", report.CompressionRatio, report.PhysicalSavingsPct)
	}
	if report.QuotaLimitBytes <= 0 {
		fmt.Println("FUSE quota: unlimited")
	} else {
		remaining := report.QuotaLimitBytes - report.LogicalBytes
		if remaining < 0 {
			remaining = 0
		}
		fmt.Printf("FUSE quota: %s / %s，剩余 %s\n", formatBytes(report.LogicalBytes), formatBytes(report.QuotaLimitBytes), formatBytes(remaining))
	}
}

// ParseBytes accepts plain bytes and binary units such as MiB/GiB. Decimal
// units are accepted too, which keeps shell scripts compatible with common
// quota conventions.
func ParseBytes(value string) (int64, error) {
	text := strings.TrimSpace(strings.ToLower(value))
	if text == "" || text == "unlimited" || text == "none" {
		return 0, nil
	}
	units := []struct {
		suffix string
		factor uint64
	}{
		{"kib", 1 << 10}, {"mib", 1 << 20}, {"gib", 1 << 30}, {"tib", 1 << 40}, {"pib", 1 << 50},
		{"kb", 1000}, {"mb", 1000 * 1000}, {"gb", 1000 * 1000 * 1000}, {"tb", 1000 * 1000 * 1000 * 1000}, {"pb", 1000 * 1000 * 1000 * 1000 * 1000},
		{"k", 1 << 10}, {"m", 1 << 20}, {"g", 1 << 30}, {"t", 1 << 40}, {"p", 1 << 50},
		{"b", 1},
	}
	factor := uint64(1)
	number := text
	for _, unit := range units {
		if strings.HasSuffix(text, unit.suffix) {
			factor = unit.factor
			number = strings.TrimSpace(strings.TrimSuffix(text, unit.suffix))
			break
		}
	}
	if number == "" || strings.HasPrefix(number, "-") {
		return 0, errors.New("必须是非负数字，例如 100GiB")
	}
	valueFloat, err := strconv.ParseFloat(number, 64)
	if err != nil || math.IsNaN(valueFloat) || math.IsInf(valueFloat, 0) {
		return 0, fmt.Errorf("无效容量 %q", value)
	}
	if valueFloat < 0 || valueFloat > float64(math.MaxInt64)/float64(factor) {
		return 0, fmt.Errorf("容量超出 int64 范围: %q", value)
	}
	result := valueFloat * float64(factor)
	if result > float64(math.MaxInt64) {
		return 0, fmt.Errorf("容量超出 int64 范围: %q", value)
	}
	return int64(result), nil
}

func formatBytes(value int64) string {
	if value < 0 {
		return "0 B"
	}
	units := []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB"}
	amount := float64(value)
	unit := 0
	for amount >= 1024 && unit < len(units)-1 {
		amount /= 1024
		unit++
	}
	if unit == 0 {
		return fmt.Sprintf("%d B", value)
	}
	return fmt.Sprintf("%.2f %s", amount, units[unit])
}

func configArg(args []string) string {
	for i, arg := range args {
		if arg == "-config" || arg == "--config" || arg == "-c" || arg == "--c" {
			if i+1 < len(args) {
				return args[i+1]
			}
		}
		for _, prefix := range []string{"-config=", "--config=", "-c=", "--c="} {
			if strings.HasPrefix(arg, prefix) {
				return strings.TrimPrefix(arg, prefix)
			}
		}
	}
	return ""
}

func ensureConfigFile(path string) error {
	if path == "" {
		return errors.New("config path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	return file.Close()
}

type configCommand struct {
	action string
	show   *configShowOptions
	set    *configSetOptions
}

func (c *configCommand) Name() string { return "config" }

func (c *configCommand) Help() string {
	return "查看或修改 ~/.compactfs/config.toml（show、path、set）"
}

func (c *configCommand) Init(args ...string) error {
	c.action = "show"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		c.action = strings.ToLower(args[0])
		args = args[1:]
	}
	switch c.action {
	case "show", "path":
		defaultConfig, err := DefaultConfigPath()
		if err != nil {
			return err
		}
		opts := &configShowOptions{}
		flags := lfhflag.NewFlagSet("compactfs config "+c.action, lfhflag.ContinueOnError)
		flags.ConfigFile(defaultConfig).Name("config").Alias("c")
		flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
		if err := flags.Parse(args); err != nil {
			return err
		}
		opts.path = flags.GetConfig().GetConfigPath()
		if opts.path == "" {
			opts.path = defaultConfig
		}
		c.show = opts
	case "set":
		configPath := configArg(args)
		if configPath == "" {
			var err error
			configPath, err = DefaultConfigPath()
			if err != nil {
				return err
			}
		} else {
			configPath = expandUser(configPath)
		}
		if err := ensureConfigFile(configPath); err != nil {
			return err
		}
		opts := &configSetOptions{}
		flags := lfhflag.NewFlagSet("compactfs config set", lfhflag.ContinueOnError)
		flags.ConfigFile(configPath).Name("config").Alias("c")
		flags.StringVar(&opts.key, "key", "", "任意配置键，例如 storage.backend")
		flags.StringVar(&opts.value, "value", "", "任意配置值")
		flags.StringVar(&opts.backend, "backend", "", "设置 storage.backend")
		flags.StringVar(&opts.metadata, "metadata", "", "设置 storage.metadata")
		flags.StringVar(&opts.cache, "cache", "", "设置 storage.cache")
		flags.StringVar(&opts.quota, "quota", "", "设置 fuse.quota_bytes，支持 KiB/MiB/GiB")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if opts.key == "" && opts.backend == "" && opts.metadata == "" && opts.cache == "" && opts.quota == "" {
			return errors.New("config set 需要 --key/--value，或 --backend、--metadata、--cache、--quota")
		}
		opts.path = flags.GetConfig().GetConfigPath()
		if opts.path == "" {
			opts.path = configPath
		}
		c.set = opts
	default:
		return fmt.Errorf("未知 config 子命令 %q，可用 show、path、set", c.action)
	}
	return nil
}

func (c *configCommand) Run(args ...string) error {
	switch c.action {
	case "show":
		return c.runShow()
	case "path":
		fmt.Println(c.show.path)
		return nil
	case "set":
		return c.runSet()
	default:
		return fmt.Errorf("未知 config 子命令 %q", c.action)
	}
}

type configShowOptions struct {
	path string
	json bool
}

type configSetOptions struct {
	path     string
	key      string
	value    string
	backend  string
	metadata string
	cache    string
	quota    string
}

func (c *configCommand) runShow() error {
	config := lfhflag.NewFlagSet("compactfs config show", lfhflag.ContinueOnError)
	config.ConfigFile(c.show.path).Name("config").Alias("c")
	if err := config.Parse(nil); err != nil {
		return err
	}
	settings := config.GetConfig().GetAllConfigValues()
	redactS3Credentials(settings, "")
	if c.show.json {
		return json.NewEncoder(os.Stdout).Encode(struct {
			Path     string         `json:"path"`
			Settings map[string]any `json:"settings"`
		}{c.show.path, settings})
	}
	fmt.Printf("配置文件: %s\n", c.show.path)
	if len(settings) == 0 {
		fmt.Println("（文件不存在或尚未配置）")
		return nil
	}
	for key, value := range settings {
		fmt.Printf("%s = %v\n", key, value)
	}
	return nil
}

func (c *configCommand) runSet() error {
	if c.set.key != "" && c.set.value == "" {
		return errors.New("使用 --key 时必须同时提供 --value")
	}
	if err := ensureConfigFile(c.set.path); err != nil {
		return err
	}
	config := lfhflag.NewFlagSet("compactfs config set", lfhflag.ContinueOnError)
	config.ConfigFile(c.set.path).Name("config").Alias("c")
	file := config.GetConfig()
	if c.set.key != "" {
		file.WriteToConfig("", c.set.key, c.set.value)
	}
	if c.set.backend != "" {
		file.WriteToConfig("storage", "backend", c.set.backend)
	}
	if c.set.metadata != "" {
		file.WriteToConfig("storage", "metadata", c.set.metadata)
	}
	if c.set.cache != "" {
		file.WriteToConfig("storage", "cache", c.set.cache)
	}
	if c.set.quota != "" {
		limit, err := ParseBytes(c.set.quota)
		if err != nil {
			return fmt.Errorf("解析 quota: %w", err)
		}
		file.WriteToConfig("fuse", "quota_bytes", limit)
	}
	fmt.Printf("已更新配置: %s\n", c.set.path)
	return nil
}

func expandUser(path string) string {
	if path == "~" || strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err == nil {
			if path == "~" {
				return home
			}
			return filepath.Join(home, strings.TrimPrefix(path, "~/"))
		}
	}
	return path
}
