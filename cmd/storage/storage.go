package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

// Flags keeps mount and blk on one config/codec/writeback implementation.
func Flags(command string, blockMode bool) (*Profile, *lfhflag.FlagSet, error) {
	defaultConfig, err := conf.DefaultPath()
	if err != nil {
		return nil, nil, err
	}
	defaultBackend, defaultMetadata, defaultCache, err := DefaultPaths()
	if err != nil {
		return nil, nil, err
	}
	storageGroup, chunkGroup, quotaGroup := "storage", "compression", "fuse"
	if blockMode {
		root := filepath.Join(filepath.Dir(defaultConfig), "blk")
		defaultBackend, defaultMetadata, defaultCache = filepath.Join(root, "backend"), filepath.Join(root, "metadata.db"), filepath.Join(root, "cache")
		storageGroup, chunkGroup, quotaGroup = "block.storage", "block", "block"
	}
	opts := &Profile{allowRemote: command == "compactfs mount" || command == "compactfs blk", cacheBytesText: "100GiB", chunkSizeText: "4MiB", codecName: "gzip", zstdLevel: 1, gzipLevel: 1, retryBackoff: 50 * time.Millisecond, remoteWholeFileMax: 8}
	if command == "compactfs mount" || command == "compactfs blk" {
		opts.remoteWholeFileMode = "auto"
	} else {
		opts.remoteWholeFileMode = "off"
	}
	if blockMode {
		opts.chunkSizeText = "64KiB"
	}
	flags := lfhflag.NewFlagSet(command, lfhflag.ContinueOnError)
	flags.ConfigFile(defaultConfig).Name("config").Alias("c")
	opts.BackendConfig.Flags(flags, storageGroup, defaultBackend)
	flags.StringConfigVar(&opts.remoteDataRoute, "data-route", storageGroup+".remote", "data_route", "direct", "Data 路径：direct 内外入口竞速；proxy 经 Gateway/Meta 转发")
	flags.StringConfigVar(&opts.remoteServer, "server", storageGroup+".remote", "server", "", "远程 Meta/Gateway http(s) 地址；使用远端卷参数")
	flags.StringConfigVar(&opts.remoteCredentials, "cluster-credentials", storageGroup+".remote", "credentials", "", "server init 生成的 client/reader JSON 身份文件")
	flags.StringConfigVar(&opts.remoteConsistency, "consistency", storageGroup+".remote", "consistency", string(option.ConsistencyStrict), "远端一致性：strict（默认）或 eventual")
	flags.StringConfigVar(&opts.remoteHomeEpoch, "home-epoch", storageGroup+".remote", "home_epoch", "", "远端 authority HomeEpoch 栅栏；不填则接受服务端当前代")
	flags.Uint64ConfigVar(&opts.remoteMinSeq, "min-seq", storageGroup+".remote", "min_seq", 0, "远端 authority 至少已提交的序列号")
	flags.DurationConfigVar(&opts.remoteMetadataTTL, "client-metadata-cache-ttl", storageGroup+".remote", "metadata_cache_ttl", 0, "客户端元数据缓存期限；0 严格远端读取，正值启用异步失效且允许短暂旧值，最大 1m")
	flags.IntConfigVar(&opts.remoteMetadataEntries, "client-metadata-cache-entries", storageGroup+".remote", "metadata_cache_entries", 4096, "客户端元数据缓存总条目上限，最大 65536")
	flags.StringConfigVar(&opts.remoteMetadataBytes, "client-metadata-cache-bytes", storageGroup+".remote", "metadata_cache_bytes", "8MiB", "客户端元数据缓存字节预算，最大 256MiB")
	flags.DurationConfigVar(&opts.remoteWholeFileWindow, "client-whole-file-coalesce-window", storageGroup+".remote", "whole_file_coalesce_window", 0, "远端 scalar whole-file close 并发聚合窗口；auto/on 下 0 使用 25µs，最大 25ms")
	flags.StringConfigVar(&opts.remoteWholeFileMode, "client-whole-file-coalesce", storageGroup+".remote", "whole_file_coalesce", opts.remoteWholeFileMode, "远端 scalar whole-file 聚合：auto（默认 25µs）、on 或 off")
	flags.IntConfigVar(&opts.remoteWholeFileMax, "client-whole-file-coalesce-max", storageGroup+".remote", "whole_file_coalesce_max", 8, "每个聚合组的文件数上限 2..8；仅 auto/on 生效")
	flags.StringConfigVar(&opts.metadataPath, "metadata", storageGroup, "metadata", defaultMetadata, "元数据路径：bbolt 文件或 Pebble/native 目录")
	opts.MetadataSelection.Flags(flags, storageGroup)
	flags.IntConfigVar(&opts.directoryPageSize, "directory-page-size", storageGroup, "directory_page_size", meta.DefaultDirectoryPageSize, "目录读取分页上限，1..4096，FUSE/Afero 共用")
	flags.StringConfigVar(&opts.statFSMode, "statfs-mode", storageGroup, "statfs_mode", "logical", "容量显示：logical 逻辑用量（默认），physical 后端真实容量；不改变写入配额")
	backupGroup := storageGroup + ".backup"
	flags.BoolConfigVar(&opts.metadataBackup, "metadata-backup", backupGroup, "enabled", true, "自动把可独立恢复的元数据快照上传 backend")
	flags.DurationConfigVar(&opts.backupInterval, "metadata-backup-interval", backupGroup, "interval", 5*time.Minute, "元数据自动备份间隔")
	flags.DurationConfigVar(&opts.backupTimeout, "metadata-backup-timeout", backupGroup, "timeout", 10*time.Minute, "一次元数据备份的时间上限")
	flags.IntConfigVar(&opts.backupRetention, "metadata-backup-retain", backupGroup, "retain", 7, "每卷保留的元数据备份数")
	flags.StringConfigVar(&opts.backupPrefix, "metadata-backup-prefix", backupGroup, "prefix", meta.DefaultBackupPrefix, "backend 元数据备份前缀")
	historyGroup := storageGroup + ".history"
	flags.BoolConfigVar(&opts.historyEnabled, "history", historyGroup, "enabled", false, "记录逐次修改前版本；每次写等待 backend，默认关闭")
	flags.IntConfigVar(&opts.historyVersions, "history-max-versions", historyGroup, "max_versions", 64, "每 inode 保留历史版本数；0 默认")
	flags.DurationConfigVar(&opts.historyAge, "history-max-age", historyGroup, "max_age", 7*24*time.Hour, "历史记录保留时间；0 默认")
	flags.StringConfigVar(&opts.historyBytesText, "history-max-bytes", historyGroup, "max_bytes", "256MiB", "全卷历史记录容量（不含旧 chunk），0 默认")
	flags.StringConfigVar(&opts.historyMode, "history-mode", historyGroup, "mode", "backend", "历史写入模式：backend 逐次确认，journal 本地增量异步提交")
	flags.StringConfigVar(&opts.historyJournalBytes, "history-journal-bytes", historyGroup, "journal_bytes", "64MiB", "本地增量日志上限；仅 journal 模式")
	flags.StringConfigVar(&opts.historyJournalCodec, "history-journal-codec", historyGroup, "journal_codec", "minlz", "本地日志轻量编码：minlz 或 raw；不改变 backend 算法")
	flags.BoolVar(&opts.newVolume, "new-volume", false, "显式在已有备份的 backend 创建新卷；元数据丢失时应使用 rebuild")
	flags.StringConfigVar(&opts.cacheRoot, "cache", storageGroup, "cache", defaultCache, "可选 SSD cache 目录；留空则禁用")
	flags.StringConfigVar(&opts.cacheBytesText, "cache-bytes", storageGroup, "cache_bytes", opts.cacheBytesText, "cache 容量，支持 KiB/MiB/GiB")
	flags.BoolConfigVar(&opts.writebackEnabled, "writeback", "writeback", "enabled", true, "启用原始 chunk 的 NVMe 异步写回缓存（需要 --cache）")
	flags.StringConfigVar(&opts.writebackBytesText, "writeback-bytes", "writeback", "bytes", "0", "原始写回缓存容量；0 自动使用 cache-bytes 的 80%，其余用于编码读缓存")
	flags.StringConfigVar(&opts.syncMode, "sync-mode", "writeback", "sync_mode", "local", "fsync 边界：local 本地可恢复，backend 等待压缩及后端提交")
	flags.StringConfigVar(&opts.codecName, "codec", "compression", "codec", opts.codecName, "压缩算法：none/raw、gzip、lz4、zstd、minlz、fpga（gzip）、fpga-lz4、fpga-zstd、fpga-minlz、fpga-auto")
	flags.IntConfigVar(&opts.zstdLevel, "zstd-level", "compression", "zstd_level", opts.zstdLevel, "zstd 压缩级别，低级别优先吞吐")
	flags.IntConfigVar(&opts.gzipLevel, "gzip-level", "compression", "gzip_level", opts.gzipLevel, "gzip 压缩级别")
	flags.StringConfigVar(&opts.chunkSizeText, "chunk-size", chunkGroup, "chunk_size", opts.chunkSizeText, "raw chunk 大小，支持 KiB/MiB/GiB")
	flags.StringConfigVar(&opts.chunkingMode, "chunking", chunkGroup, "chunking", chunk.Fixed, "分块策略：fixed 或 fastcdc（别名 cdc），创建卷时固定")
	flags.StringConfigVar(&opts.chunkMinText, "chunk-min", chunkGroup, "chunk_min", "0", "CDC 最小子块，0 自动")
	flags.StringConfigVar(&opts.chunkAvgText, "chunk-avg", chunkGroup, "chunk_avg", "0", "CDC 目标子块（2 的幂），0 为 raw 窗口的约 1/8")
	flags.StringConfigVar(&opts.chunkMaxText, "chunk-max", chunkGroup, "chunk_max", "0", "CDC 最大子块，0 自动；不超过 chunk-size")
	flags.IntConfigVar(&opts.workers, "workers", "writeback", "workers", opts.workers, "本地 raw 写入及后台上传各自的 worker 数，0 使用默认值")
	flags.IntConfigVar(&opts.writeQueue, "write-queue", "writeback", "write_queue", opts.writeQueue, "本地 raw 写入队列和可变缓冲阈值；无原始写回缓存时为编码队列长度")
	flags.StringConfigVar(&opts.readCacheText, "read-cache-bytes", "read", "cache_bytes", "128MiB", "共享解压内存缓存容量，0 禁用缓存和预取")
	flags.IntConfigVar(&opts.readWorkers, "read-workers", "read", "workers", 4, "后端读取和解压的最大并发数")
	flags.BoolConfigVar(&opts.readRawRefill, "read-raw-refill", "read", "raw_refill", true, "异步回填解压后的 raw SSD 缓存，脏写优先且空间不足时跳过")
	flags.IntConfigVar(&opts.readAhead, "read-ahead", "read", "ahead", 4, "顺序读取预取 chunk 数，0 禁用预取")
	flags.IntConfigVar(&opts.chunkAttempts, "chunk-attempts", "writeback", "chunk_attempts", opts.chunkAttempts, "单 chunk 最大尝试次数，0 使用默认值")
	flags.DurationConfigVar(&opts.retryBackoff, "retry-backoff", "writeback", "retry_backoff", opts.retryBackoff, "重试初始退避时间")
	flags.StringConfigVar(&opts.quotaText, "quota", quotaGroup, "quota_bytes", "0", "逻辑容量上限，支持 KiB/MiB/GiB；0 表示不限")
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
	opts.prediction.Flags(flags, "worker-")
	if !blockMode {
		opts.FUSEConfig.Flags(flags)
	}
	return opts, flags, nil
}

// Validate checks the parsed configuration and normalizes paths without
// starting a storage runtime. Remote profiles are accepted only by mount/blk.
func (opts *Profile) Validate() error {
	consistency, err := opts.RemoteConsistency()
	if err != nil {
		return err
	}
	if _, err := opts.MetadataClientCache(); err != nil {
		return err
	}
	coalesce, err := opts.RemoteWholeFileCoalesce()
	if err != nil {
		return err
	}
	opts.statFSMode = strings.ToLower(strings.TrimSpace(opts.statFSMode))
	if opts.statFSMode == "" {
		opts.statFSMode = "logical"
	}
	if opts.statFSMode != "logical" && opts.statFSMode != "physical" {
		return errors.New("statfs-mode 必须为 logical 或 physical")
	}
	if opts.remoteServer != "" || opts.remoteCredentials != "" {
		if !opts.allowRemote {
			return errors.New("远程配置仅支持 mount/blk；离线维护不能操作远端卷")
		}
		if opts.remoteCredentials == "" {
			return errors.New("--server 需要 --cluster-credentials")
		}
		cfg, e := cluster.LoadConfig(conf.ExpandUser(opts.remoteCredentials))
		if e != nil {
			return e
		}
		if cfg.Role != "client" && cfg.Role != "reader" {
			return errors.New("远程导出需要 client/reader 身份")
		}
		if opts.remoteServer == "" {
			opts.remoteServer = cfg.MetaServer
		}
		if opts.newVolume {
			return errors.New("远程 mount 不允许 --new-volume")
		}
		_ = consistency
		_ = coalesce
		return nil
	}
	if consistency.Mode != option.ConsistencyStrict || consistency.HomeEpoch != "" || consistency.MinSeq != 0 {
		return errors.New("consistency/home-epoch/min-seq 仅用于远程 mount/blk")
	}
	if opts.remoteMetadataTTL != 0 {
		return errors.New("client-metadata-cache-ttl 仅用于远程 mount/blk")
	}
	if coalesce != nil {
		return errors.New("client-whole-file-coalesce-window 仅用于远程 mount/blk")
	}

	if _, err := opts.HistoryConfig(); err != nil {
		return err
	}
	if opts.historyEnabled && opts.historyMode == "journal" && (!opts.writebackEnabled || opts.cacheRoot == "" || opts.cacheRoot == "none") {
		return errors.New("history journal 需要启用 writeback 并指定持久 cache")
	}
	if _, err := opts.MetadataSelection.Options(opts.metadataPath); err != nil {
		return err
	}
	if opts.directoryPageSize < 1 || opts.directoryPageSize > meta.MaxDirectoryPageSize {
		return errors.New("directory-page-size 必须在 1 到 4096 之间")
	}
	if _, err := storageChunking(opts); err != nil {
		return err
	}
	if opts.backupInterval <= 0 || opts.backupTimeout <= 0 || opts.backupRetention <= 0 {
		return errors.New("metadata-backup-interval、metadata-backup-timeout 和 metadata-backup-retain 必须为正数")
	}
	if opts.fpgaCores < 1 || opts.fpgaCores > 4 {
		return errors.New("fpga-cores 必须在 1 到 4 之间")
	}
	if err := opts.BackendConfig.Validate(); err != nil {
		return err
	}
	if opts.metadataPath == "" {
		return errors.New("metadata 路径不能为空")
	}
	opts.metadataPath = conf.ExpandUser(opts.metadataPath)
	opts.cacheRoot = conf.ExpandUser(opts.cacheRoot)
	opts.workerSocket = conf.ExpandUser(opts.workerSocket)
	opts.workerBinary = conf.ExpandUser(opts.workerBinary)
	if _, err := opts.prediction.Build(); err != nil {
		return err
	}
	if opts.workerMode != "auto" && opts.workerMode != "external" && opts.workerMode != "local" {
		return errors.New("worker-mode 必须为 auto、external 或 local")
	}
	if opts.workerProcs <= 0 || opts.workerConcurrency <= 0 || opts.workerTimeout <= 0 {
		return errors.New("worker-max-procs、worker-concurrency 和 worker-timeout 必须为正数")
	}
	if opts.retryBackoff < 0 || opts.MaxWrite < 0 {
		return errors.New("retry-backoff 和 max-write 不能为负数")
	}
	if _, err := conf.ParseBytes(opts.readCacheText); err != nil {
		return fmt.Errorf("解析 read-cache-bytes: %w", err)
	}
	if opts.readWorkers <= 0 || opts.readAhead < 0 {
		return errors.New("read-workers 必须为正数，read-ahead 不能为负数")
	}
	if opts.syncMode != "local" && opts.syncMode != "backend" {
		return errors.New("sync-mode 必须为 local 或 backend")
	}
	return nil
}

// Runtime owns a local core, codec and resources it opened. Close drains the
// core before releasing codec, native DB and writer locks in reverse order.
type Runtime struct {
	FileSystem *core.FileSystem
	Codec      codec.Codec
	Backend    backend.Backend
	closers    []func() error
	once       sync.Once
	closeErr   error
}

func (r *Runtime) Close() error {
	r.once.Do(func() {
		for i := len(r.closers) - 1; i >= 0; i-- {
			r.closeErr = errors.Join(r.closeErr, r.closers[i]())
		}
	})
	return r.closeErr
}

// Open creates a complete local runtime. BackendConfig.Open opens only the
// object backend and does not perform this ownership or core construction.
func Open(opts *Profile) (_ *Runtime, err error) {
	return OpenWithCodec(opts, nil, nil)
}

// OpenWithCodec lets a server replace its new-write codec while keeping
// cache, staging, metadata and backend setup identical. Ownership of primary
// and closeCodec transfers to the returned runtime, including on setup errors.
// OpenWithCodec takes ownership of closeCodec immediately, including every
// early validation failure. Injected namespace resources remain borrowed.
func OpenWithCodec(opts *Profile, primary codec.Codec, closeCodec func() error) (_ *Runtime, err error) {
	r := &Runtime{}
	if closeCodec != nil {
		r.closers = append(r.closers, closeCodec)
	}
	defer func() {
		if err != nil {
			_ = r.Close()
		}
	}()
	if opts.remoteServer != "" || opts.remoteCredentials != "" {
		return nil, errors.New("remote configuration requires OpenExport")
	}
	metadata, err := opts.MetadataSelection.Options(opts.metadataPath)
	if err != nil {
		return nil, err
	}
	chunking, err := storageChunking(opts)
	if err != nil {
		return nil, err
	}
	if opts.injectMetadata == nil || !opts.injectMetadataLocked {
		unlock, lockErr := utils.LockState(opts.metadataPath)
		if lockErr != nil {
			return nil, lockErr
		}
		r.closers = append(r.closers, func() error { unlock(); return nil })
	}
	if opts.requireExistingVolume {
		if _, err := os.Stat(opts.metadataPath); err != nil {
			return nil, fmt.Errorf("existing filesystem metadata required: %w", err)
		}
	}
	if opts.requireNewVolume {
		if _, statErr := os.Lstat(opts.metadataPath); statErr == nil {
			return nil, errors.New("new filesystem metadata already exists; refusing to overwrite")
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return nil, statErr
		}
	}
	objects := opts.injectBackend
	ownedBackend := objects == nil
	if objects == nil {
		objects, err = opts.BackendConfig.Open(context.Background())
	}
	if err != nil {
		return nil, err
	}
	if ownedBackend {
		if closer, ok := objects.(io.Closer); ok {
			r.closers = append(r.closers, closer.Close)
		}
	}
	r.Backend = objects
	if _, statErr := os.Stat(opts.metadataPath); errors.Is(statErr, os.ErrNotExist) && !opts.newVolume {
		backups, listErr := (meta.BackupStore{Backend: objects, Prefix: opts.backupPrefix}).List(context.Background())
		if listErr != nil {
			return nil, fmt.Errorf("check remote metadata backups: %w", listErr)
		}
		if len(backups) > 0 {
			return nil, errors.New("本地 metadata.db 缺失，但 backend 存在元数据备份；先用 compactfs rebuild 恢复，创建独立新卷请显式指定 --new-volume")
		}
	} else if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return nil, statErr
	}
	var localCache *cache.Cache
	var staging *writer.Store
	if opts.cacheRoot != "" {
		cacheBytes, parseErr := conf.ParseBytes(opts.cacheBytesText)
		if parseErr != nil {
			return nil, fmt.Errorf("解析 cache-bytes: %w", parseErr)
		}
		if cacheBytes <= 0 {
			return nil, errors.New("cache-bytes 必须大于 0；禁用 cache 请把 --cache 设为空")
		}
		encodedBytes := cacheBytes
		if opts.writebackEnabled {
			rawBytes, parseErr := conf.ParseBytes(opts.writebackBytesText)
			if parseErr != nil {
				return nil, fmt.Errorf("解析 writeback-bytes: %w", parseErr)
			}
			if rawBytes == 0 {
				rawBytes = cacheBytes / 5 * 4
			}
			chunkBytes, parseErr := conf.ParseBytes(opts.chunkSizeText)
			if parseErr != nil {
				return nil, fmt.Errorf("解析 chunk-size: %w", parseErr)
			}
			if rawBytes < chunkBytes || rawBytes >= cacheBytes {
				return nil, errors.New("writeback-bytes 必须至少容纳一个 chunk 且小于 cache-bytes")
			}
			encodedBytes -= rawBytes
			owner, absErr := filepath.Abs(opts.metadataPath)
			if absErr != nil {
				return nil, absErr
			}
			staging, err = writer.Open(filepath.Join(opts.cacheRoot, "writeback"), rawBytes, filepath.Clean(owner))
			if err != nil {
				return nil, err
			}
			r.closers = append(r.closers, staging.Close)
		}
		localCache, err = cache.New(opts.cacheRoot, encodedBytes)
		if err != nil {
			return nil, err
		}
	}
	if primary == nil {
		primary, closeCodec, err = OpenCodec(opts)
		if err != nil {
			return nil, err
		}
		r.closers = append(r.closers, closeCodec)
	}
	chunkSize, err := conf.ParseBytes(opts.chunkSizeText)
	if err != nil || chunkSize <= 0 || chunkSize > int64(^uint(0)>>1) {
		if err == nil {
			err = errors.New("必须大于 0 且适合当前平台 int")
		}
		return nil, fmt.Errorf("解析 chunk-size: %w", err)
	}
	quotaBytes, err := conf.ParseBytes(opts.quotaText)
	if err != nil {
		return nil, fmt.Errorf("解析 quota: %w", err)
	}
	store := &chunk.Store{Backend: objects, Codec: primary, Cache: localCache, MaxAttempts: opts.chunkAttempts, RetryBackoff: opts.retryBackoff}
	readBytes, _ := conf.ParseBytes(opts.readCacheText) // Validated during Init.
	if provider, ok := primary.(interface{ Decoders() map[string]codec.Codec }); ok {
		store.Decoders = provider.Decoders()
	}
	shared := []option.Option{
		option.WithCache(localCache),
		option.WithStaging(staging),
		option.WithSyncBackend(opts.syncMode == "backend"),
		option.WithChunkSize(int(chunkSize)),
		option.WithChunking(chunking),
		option.WithDirectoryPageSize(opts.directoryPageSize),
		option.WithWorkers(opts.workers),
		option.WithChunkAdmission(opts.chunkAdmission),
		option.WithWriteQueue(opts.writeQueue),
		option.WithRead(option.ReadConfig{CacheBytes: readBytes, Workers: opts.readWorkers, Ahead: opts.readAhead, RawRefill: opts.readRawRefill}),
		option.WithChunkRetry(opts.chunkAttempts, opts.retryBackoff),
		option.WithQuotaBytes(quotaBytes),
		option.WithStatFSMode(opts.statFSMode),
	}
	coreConfig := option.Config{Chunks: store}
	if opts.injectMetadata != nil {
		namespace, openErr := meta.OpenNamespace(context.Background(), opts.injectMetadata)
		if openErr != nil {
			return nil, openErr
		}
		coreConfig.Namespace = namespace
	} else {
		shared = append(shared, option.WithMetadata(metadata))
	}
	if opts.metadataBackup {
		shared = append(shared, option.WithMetadataBackup(option.MetadataBackupConfig{
			Interval: opts.backupInterval, Timeout: opts.backupTimeout, Retention: opts.backupRetention, Prefix: opts.backupPrefix,
		}))
	}
	if opts.historyEnabled {
		history, err := opts.HistoryConfig()
		if err != nil {
			return nil, err
		}
		shared = append(shared, option.WithHistory(history))
	}
	filesystem, err := core.New(coreConfig, shared...)
	if err != nil {
		return nil, err
	}
	r.FileSystem, r.Codec = filesystem, primary
	r.closers = append(r.closers, filesystem.Close)
	return r, nil
}

func storageChunking(opts *Profile) (chunk.ChunkingOptions, error) {
	values := []string{opts.chunkSizeText, opts.chunkMinText, opts.chunkAvgText, opts.chunkMaxText}
	sizes := make([]int, 4)
	for i, text := range values {
		size, err := conf.ParseBytes(text)
		if err != nil || size > int64(^uint(0)>>1) {
			return chunk.ChunkingOptions{}, errors.New("chunk size 参数无效或超出 int")
		}
		sizes[i] = int(size)
	}
	return (chunk.ChunkingOptions{Mode: opts.chunkingMode, MinSize: sizes[1], AvgSize: sizes[2], MaxSize: sizes[3]}).Normalize(sizes[0])
}
