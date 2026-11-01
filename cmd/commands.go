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

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/cache"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/codecworker"
	compactfsfs "github.com/lfhy/compactfs/fs"
	"github.com/lfhy/compactfs/metadata"
	"github.com/lfhy/compactfs/quota"
	"github.com/lfhy/compactfs/writeback"
	lfhflag "github.com/lfhy/flag"
	fpgagzip "github.com/lfhy/fpga-gzip"
)

// Main runs the compactfs CLI and returns an error suitable for printing by the
// root main package. The command parser is github.com/lfhy/flag so config file,
// environment and command-line values follow one consistent precedence rule.
func Main(args []string) error {
	root := lfhflag.NewFlagSet("compactfs", lfhflag.ContinueOnError)
	root.RegisterCommand(&mountCommand{})
	root.RegisterCommand(&workerCommand{})
	root.RegisterCommand(&quotaCommand{})
	root.RegisterCommand(&configCommand{})
	root.RegisterCommand(&statCommand{})
	root.RegisterCommand(&logCommand{})
	root.RegisterCommand(&syncCommand{})
	root.AliasCmd("quota", "usage")
	root.AliasCmd("quota", "stats")
	root.AliasCmd("config", "cfg")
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
	opts *mountOptions
}

type mountOptions struct {
	backendRoot        string
	metadataPath       string
	cacheRoot          string
	cacheBytesText     string
	writebackEnabled   bool
	writebackBytesText string
	syncMode           string
	codecName          string
	zstdLevel          int
	gzipLevel          int
	chunkSizeText      string
	workers            int
	writeQueue         int
	readCacheText      string
	readWorkers        int
	readRawRefill      bool
	readAhead          int
	chunkAttempts      int
	retryBackoff       time.Duration
	quotaText          string
	allowOther         bool
	maxWrite           int
	fpgaUserDevice     string
	fpgaH2CDevice      string
	fpgaC2HDevice      string
	fpgaCores          int
	fpgaOpenGuard      func() error
	workerMode         string
	workerSocket       string
	workerBinary       string
	workerProcs        int
	workerConcurrency  int
	workerTimeout      time.Duration
	workerMaxChunk     string
	prediction         predictionOptions
	mountpoint         string
}

func (c *mountCommand) Name() string { return "mount" }

func (c *mountCommand) Help() string {
	return "启动 compactfs FUSE 挂载（默认读取 ~/.compactfs/config.toml）"
}

func (c *mountCommand) Init(args ...string) error {
	defaultConfig, err := DefaultConfigPath()
	if err != nil {
		return err
	}
	defaultBackend, defaultMetadata, defaultCache, err := defaultStoragePaths()
	if err != nil {
		return err
	}
	opts := &mountOptions{cacheBytesText: "100GiB", chunkSizeText: "4MiB", codecName: "gzip", zstdLevel: 1, gzipLevel: 1, retryBackoff: 50 * time.Millisecond, maxWrite: 1 << 20}
	flags := lfhflag.NewFlagSet("compactfs mount", lfhflag.ContinueOnError)
	flags.ConfigFile(defaultConfig).Name("config")
	flags.StringConfigVar(&opts.backendRoot, "backend", "storage", "backend", defaultBackend, "本地 backend 根目录")
	flags.StringConfigVar(&opts.metadataPath, "metadata", "storage", "metadata", defaultMetadata, "append-only metadata 日志路径")
	flags.StringConfigVar(&opts.cacheRoot, "cache", "storage", "cache", defaultCache, "可选 SSD cache 目录；留空则禁用")
	flags.StringConfigVar(&opts.cacheBytesText, "cache-bytes", "storage", "cache_bytes", opts.cacheBytesText, "cache 容量，支持 KiB/MiB/GiB")
	flags.BoolConfigVar(&opts.writebackEnabled, "writeback", "writeback", "enabled", true, "启用原始 chunk 的 NVMe 异步写回缓存（需要 --cache）")
	flags.StringConfigVar(&opts.writebackBytesText, "writeback-bytes", "writeback", "bytes", "0", "原始写回缓存容量；0 自动使用 cache-bytes 的 80%，其余用于编码读缓存")
	flags.StringConfigVar(&opts.syncMode, "sync-mode", "writeback", "sync_mode", "local", "fsync 边界：local 本地可恢复，backend 等待压缩及后端提交")
	flags.StringConfigVar(&opts.codecName, "codec", "compression", "codec", opts.codecName, "压缩算法：none/raw、gzip、lz4、zstd、minlz、fpga（gzip）、fpga-lz4、fpga-zstd、fpga-minlz、fpga-auto")
	flags.IntConfigVar(&opts.zstdLevel, "zstd-level", "compression", "zstd_level", opts.zstdLevel, "zstd 压缩级别，低级别优先吞吐")
	flags.IntConfigVar(&opts.gzipLevel, "gzip-level", "compression", "gzip_level", opts.gzipLevel, "gzip 压缩级别")
	flags.StringConfigVar(&opts.chunkSizeText, "chunk-size", "compression", "chunk_size", opts.chunkSizeText, "raw chunk 大小，支持 KiB/MiB/GiB")
	flags.IntConfigVar(&opts.workers, "workers", "writeback", "workers", opts.workers, "本地 raw 写入及后台上传各自的 worker 数，0 使用默认值")
	flags.IntConfigVar(&opts.writeQueue, "write-queue", "writeback", "write_queue", opts.writeQueue, "本地 raw 写入队列和可变缓冲阈值；无原始写回缓存时为编码队列长度")
	flags.StringConfigVar(&opts.readCacheText, "read-cache-bytes", "read", "cache_bytes", "128MiB", "共享解压内存缓存容量，0 禁用缓存和预取")
	flags.IntConfigVar(&opts.readWorkers, "read-workers", "read", "workers", 4, "后端读取和解压的最大并发数")
	flags.BoolConfigVar(&opts.readRawRefill, "read-raw-refill", "read", "raw_refill", true, "异步回填解压后的 raw SSD 缓存，脏写优先且空间不足时跳过")
	flags.IntConfigVar(&opts.readAhead, "read-ahead", "read", "ahead", 4, "顺序读取预取 chunk 数，0 禁用预取")
	flags.IntConfigVar(&opts.chunkAttempts, "chunk-attempts", "writeback", "chunk_attempts", opts.chunkAttempts, "单 chunk 最大尝试次数，0 使用默认值")
	flags.DurationConfigVar(&opts.retryBackoff, "retry-backoff", "writeback", "retry_backoff", opts.retryBackoff, "重试初始退避时间")
	flags.StringConfigVar(&opts.quotaText, "quota", "fuse", "quota_bytes", "0", "逻辑容量上限，支持 KiB/MiB/GiB；0 表示不限")
	flags.BoolConfigVar(&opts.allowOther, "allow-other", "fuse", "allow_other", false, "允许其他用户访问挂载点")
	flags.IntConfigVar(&opts.maxWrite, "max-write", "fuse", "max_write", opts.maxWrite, "FUSE 单次读写协商上限")
	flags.StringConfigVar(&opts.fpgaUserDevice, "fpga-user-device", "fpga", "user", "/dev/xdma0_user", "FPGA XDMA user BAR 设备")
	flags.StringConfigVar(&opts.fpgaH2CDevice, "fpga-h2c-device", "fpga", "h2c", "/dev/xdma0_h2c_0", "FPGA XDMA H2C 设备")
	flags.StringConfigVar(&opts.fpgaC2HDevice, "fpga-c2h-device", "fpga", "c2h", "/dev/xdma0_c2h_0", "FPGA XDMA C2H 设备")
	flags.IntConfigVar(&opts.fpgaCores, "fpga-cores", "fpga", "cores", 1, "最多使用的独立 FPGA 核，1 到 4；多算法 worker 按镜像核数限制")
	flags.StringConfigVar(&opts.workerMode, "worker-mode", "worker", "mode", "auto", "算法进程：auto 自动拉起、external 外部服务、local 进程内")
	flags.StringConfigVar(&opts.workerSocket, "worker-socket", "worker", "socket", "", "连接外部算法 worker 的 Unix socket")
	flags.StringConfigVar(&opts.workerBinary, "worker-binary", "worker", "binary", "", "自动拉起的独立 worker 二进制路径，默认当前程序")
	flags.IntConfigVar(&opts.workerProcs, "worker-max-procs", "worker", "max_procs", 4, "算法进程 GOMAXPROCS，不改变 FUSE 调度器")
	flags.IntConfigVar(&opts.workerConcurrency, "worker-concurrency", "worker", "concurrency", 4, "算法进程并发 chunk 数")
	flags.DurationConfigVar(&opts.workerTimeout, "worker-timeout", "worker", "timeout", 30*time.Second, "算法请求及重连时间上限")
	flags.StringConfigVar(&opts.workerMaxChunk, "worker-max-chunk", "worker", "max_chunk", "64MiB", "算法 worker 最大 raw chunk 大小")
	opts.prediction.flags(flags, "worker-")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 1 {
		return errors.New("mount 需要一个挂载点，例如 compactfs mount /mnt/compactfs")
	}
	opts.mountpoint = expandUser(flags.Args()[0])
	if opts.fpgaCores < 1 || opts.fpgaCores > 4 {
		return errors.New("fpga-cores 必须在 1 到 4 之间")
	}
	if opts.backendRoot == "" || opts.metadataPath == "" {
		return errors.New("backend 和 metadata 路径不能为空")
	}
	opts.backendRoot = expandUser(opts.backendRoot)
	opts.metadataPath = expandUser(opts.metadataPath)
	opts.cacheRoot = expandUser(opts.cacheRoot)
	opts.workerSocket = expandUser(opts.workerSocket)
	opts.workerBinary = expandUser(opts.workerBinary)
	if _, err := opts.prediction.build(); err != nil {
		return err
	}
	if opts.workerMode != "auto" && opts.workerMode != "external" && opts.workerMode != "local" {
		return errors.New("worker-mode 必须为 auto、external 或 local")
	}
	if opts.workerProcs <= 0 || opts.workerConcurrency <= 0 || opts.workerTimeout <= 0 {
		return errors.New("worker-max-procs、worker-concurrency 和 worker-timeout 必须为正数")
	}
	if opts.retryBackoff < 0 || opts.maxWrite < 0 {
		return errors.New("retry-backoff 和 max-write 不能为负数")
	}
	if _, err := ParseBytes(opts.readCacheText); err != nil {
		return fmt.Errorf("解析 read-cache-bytes: %w", err)
	}
	if opts.readWorkers <= 0 || opts.readAhead < 0 {
		return errors.New("read-workers 必须为正数，read-ahead 不能为负数")
	}
	if opts.syncMode != "local" && opts.syncMode != "backend" {
		return errors.New("sync-mode 必须为 local 或 backend")
	}
	c.opts = opts
	return nil
}

func (c *mountCommand) Run(args ...string) error {
	if c.opts == nil {
		return errors.New("mount 参数未初始化")
	}
	opts := c.opts
	if err := os.MkdirAll(opts.mountpoint, 0o755); err != nil {
		return fmt.Errorf("create mountpoint: %w", err)
	}
	objects, err := backend.NewLocal(opts.backendRoot)
	if err != nil {
		return err
	}
	engine, err := metadata.OpenLog(opts.metadataPath, metadata.LogOptions{})
	if err != nil {
		return err
	}
	defer engine.Close()
	namespace, err := metadata.OpenNamespace(context.Background(), engine)
	if err != nil {
		return err
	}

	var localCache *cache.Cache
	var staging *writeback.Store
	if opts.cacheRoot != "" {
		cacheBytes, parseErr := ParseBytes(opts.cacheBytesText)
		if parseErr != nil {
			return fmt.Errorf("解析 cache-bytes: %w", parseErr)
		}
		if cacheBytes <= 0 {
			return errors.New("cache-bytes 必须大于 0；禁用 cache 请把 --cache 设为空")
		}
		encodedBytes := cacheBytes
		if opts.writebackEnabled {
			rawBytes, parseErr := ParseBytes(opts.writebackBytesText)
			if parseErr != nil {
				return fmt.Errorf("解析 writeback-bytes: %w", parseErr)
			}
			if rawBytes == 0 {
				rawBytes = cacheBytes / 5 * 4
			}
			chunkBytes, parseErr := ParseBytes(opts.chunkSizeText)
			if parseErr != nil {
				return fmt.Errorf("解析 chunk-size: %w", parseErr)
			}
			if rawBytes < chunkBytes || rawBytes >= cacheBytes {
				return errors.New("writeback-bytes 必须至少容纳一个 chunk 且小于 cache-bytes")
			}
			encodedBytes -= rawBytes
			owner, absErr := filepath.Abs(opts.metadataPath)
			if absErr != nil {
				return absErr
			}
			staging, err = writeback.Open(filepath.Join(opts.cacheRoot, "writeback"), rawBytes, filepath.Clean(owner))
			if err != nil {
				return err
			}
			defer staging.Close()
		}
		localCache, err = cache.New(opts.cacheRoot, encodedBytes)
		if err != nil {
			return err
		}
	}
	primary, closeCodec, err := mountCodec(opts)
	if err != nil {
		return err
	}
	defer func() { _ = closeCodec() }()
	chunkSize, err := ParseBytes(opts.chunkSizeText)
	if err != nil || chunkSize <= 0 || chunkSize > int64(^uint(0)>>1) {
		if err == nil {
			err = errors.New("必须大于 0 且适合当前平台 int")
		}
		return fmt.Errorf("解析 chunk-size: %w", err)
	}
	quotaBytes, err := ParseBytes(opts.quotaText)
	if err != nil {
		return fmt.Errorf("解析 quota: %w", err)
	}
	store := &chunk.Store{Backend: objects, Codec: primary, Cache: localCache, MaxAttempts: opts.chunkAttempts, RetryBackoff: opts.retryBackoff}
	readBytes, _ := ParseBytes(opts.readCacheText) // Validated during Init.
	if provider, ok := primary.(interface{ Decoders() map[string]codec.Codec }); ok {
		store.Decoders = provider.Decoders()
	}
	filesystem, err := compactfsfs.New(compactfsfs.Config{
		Namespace:         namespace,
		Chunks:            store,
		Cache:             localCache,
		Staging:           staging,
		SyncBackend:       opts.syncMode == "backend",
		ChunkSize:         int(chunkSize),
		Workers:           opts.workers,
		WriteQueue:        opts.writeQueue,
		Read:              &compactfsfs.ReadConfig{CacheBytes: readBytes, Workers: opts.readWorkers, Ahead: opts.readAhead, RawRefill: opts.readRawRefill},
		ChunkAttempts:     opts.chunkAttempts,
		ChunkRetryBackoff: opts.retryBackoff,
		QuotaBytes:        quotaBytes,
		Mount:             fuse.MountOptions{AllowOther: opts.allowOther, MaxWrite: opts.maxWrite, FsName: "compactfs", Name: "compactfs"},
	})
	if err != nil {
		return err
	}
	server, err := filesystem.Mount(opts.mountpoint)
	if err != nil {
		_ = filesystem.Close()
		return fmt.Errorf("mount %s: %w", opts.mountpoint, err)
	}
	fmt.Fprintf(os.Stderr, "compactfs mounted %s (codec=%s, backend=%s)\n", opts.mountpoint, primary.Name(), opts.backendRoot)

	waitDone := make(chan struct{})
	go func() {
		server.Wait()
		close(waitDone)
	}()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	select {
	case <-signals:
		_ = server.Unmount()
	case <-waitDone:
	}
	signal.Stop(signals)
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		return errors.New("等待 FUSE 卸载超时")
	}
	return filesystem.Close()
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
	var process *codecworker.Process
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
		process, err = codecworker.StartProcess(codecworker.ProcessOptions{Binary: opts.workerBinary, Log: os.Stderr,
			Args: arguments, Config: opts.prediction.configuration()})
		if err != nil {
			return nil, noop, err
		}
		socket = process.Socket
	}
	client := codecworker.NewClient(socket, opts.workerTimeout)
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
	return filepath.Join(root, "backend"), filepath.Join(root, "metadata.log"), filepath.Join(root, "cache"), nil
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
		flags.ConfigFile(defaultConfig).Name("config")
		flags.StringConfigVar(&opts.backendRoot, "backend", "storage", "backend", defaultBackend, "本地 backend 根目录")
		flags.StringConfigVar(&opts.metadataPath, "metadata", "storage", "metadata", defaultMetadata, "append-only metadata 日志路径")
		flags.StringConfigVar(&opts.cacheRoot, "cache", "storage", "cache", defaultCache, "可选 SSD cache 目录")
		flags.StringConfigVar(&opts.limitText, "limit", "fuse", "quota_bytes", "0", "quota 上限，支持 KiB/MiB/GiB；0 表示不限")
		flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
		if err := flags.Parse(args); err != nil {
			return err
		}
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
		flags.ConfigFile(configPath).Name("config")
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
	backendRoot  string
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
	if opts.backendRoot == "" {
		return errors.New("quota show 需要 --backend，或在 [storage] backend 中配置")
	}
	limit, err := ParseBytes(opts.limitText)
	if err != nil {
		return fmt.Errorf("解析 quota 上限: %w", err)
	}
	objects, err := backend.NewLocal(opts.backendRoot)
	if err != nil {
		return err
	}
	ctx := context.Background()
	var namespace *metadata.Namespace
	var engine *metadata.LogEngine
	if opts.metadataPath != "" {
		engine, err = metadata.OpenLog(opts.metadataPath, metadata.LogOptions{})
		if err != nil {
			return err
		}
		defer engine.Close()
		namespace, err = metadata.OpenNamespace(ctx, engine)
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
	flags.ConfigFile(c.set.configPath).Name("config")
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
		if arg == "-config" || arg == "--config" || arg == "-c" {
			if i+1 < len(args) {
				return args[i+1]
			}
		}
		for _, prefix := range []string{"-config=", "--config=", "-c="} {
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
		flags.ConfigFile(defaultConfig).Name("config")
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
		flags.ConfigFile(configPath).Name("config")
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
	config.ConfigFile(c.show.path).Name("config")
	if err := config.Parse(nil); err != nil {
		return err
	}
	settings := config.GetConfig().GetAllConfigValues()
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
	config.ConfigFile(c.set.path).Name("config")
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
