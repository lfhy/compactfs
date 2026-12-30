package option

import (
	"context"
	"time"

	"github.com/lfhy/compactfs/fs/cache"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// Option updates a storage configuration before core.New starts its workers.
// Options apply from left to right after Config; the last setting wins.
// A list can be reused with any export, but injected resources keep their own
// ownership rules and a chunk.Store belongs to one live engine.
type Option func(*Config)

// WithRemote selects a remote core.Access through clusterfs.Open.
func WithRemote(remote RemoteConfig) Option {
	if remote.MetadataCache != nil {
		cache := *remote.MetadataCache
		remote.MetadataCache = &cache
	}
	if remote.WholeFileCoalesce != nil {
		coalesce := *remote.WholeFileCoalesce
		remote.WholeFileCoalesce = &coalesce
	}
	return func(config *Config) {
		value := remote
		if remote.MetadataCache != nil {
			cache := *remote.MetadataCache
			value.MetadataCache = &cache
		}
		if remote.WholeFileCoalesce != nil {
			coalesce := *remote.WholeFileCoalesce
			value.WholeFileCoalesce = &coalesce
		}
		config.Remote = &value
	}
}

// WithRemoteConsistency updates only the remote consistency policy. It keeps
// the option useful for callers that construct a Config in stages while
// retaining all other RemoteConfig fields.
func WithRemoteConsistency(consistency ConsistencyConfig) Option {
	return func(config *Config) {
		if config.Remote == nil {
			config.Remote = &RemoteConfig{}
		}
		config.Remote.Consistency = consistency
	}
}

// WithNamespace injects the authoritative metadata namespace.
func WithNamespace(namespace *meta.Namespace) Option {
	return func(config *Config) { config.Namespace, config.Metadata = namespace, nil }
}

// WithMetadata selects a bbolt or Pebble database which core.New opens and
// core.Close closes. Auto detects an existing database; a new path defaults to
// bbolt. This replaces an injected namespace without opening any resources here.
// The application must exclude other writers for the lifetime of the core.
func WithMetadata(metadata meta.Options) Option {
	return func(config *Config) {
		copy := metadata
		config.Metadata, config.Namespace = &copy, nil
	}
}

// WithChunks injects the object store, codec, fallback and optional decoders.
// The option does not modify or copy the store; core initializes it once.
func WithChunks(store *chunk.Store) Option {
	return func(config *Config) { config.Chunks = store }
}

// WithChunkSize selects the raw addressing window in bytes; zero uses the
// core default. Existing volumes require their original window size.
func WithChunkSize(size int) Option {
	return func(config *Config) { config.ChunkSize = size }
}

// WithChunking selects fixed or content-defined backend chunks for a new
// volume. Core normalizes the bounds and verifies them when reopening.
func WithChunking(chunking chunk.ChunkingOptions) Option {
	return func(config *Config) { config.Chunking = chunking }
}

// WithCache sets the engine's encoded-object disk cache. Nil supplies no cache;
// it does not clear a separate cache already configured directly on Chunks.
func WithCache(encoded *cache.Cache) Option {
	return func(config *Config) { config.Cache = encoded }
}

// WithStaging sets the durable raw writeback cache. Nil selects direct backend
// writes; removing an existing raw cache requires draining its dirty data first.
func WithStaging(raw *writer.Store) Option {
	return func(config *Config) { config.Staging = raw }
}

// WithRead sets decoded caching and prefetch. ReadConfig{} disables both.
func WithRead(read ReadConfig) Option {
	return func(config *Config) {
		copy := read
		config.Read = &copy
	}
}

// WithWorkers selects local raw and background upload concurrency.
func WithWorkers(workers int) Option {
	return func(config *Config) { config.Workers = workers }
}

func WithChunkAdmission(admit func(context.Context) (func(), error)) Option {
	return func(config *Config) { config.ChunkAdmission = admit }
}

// WithWriteQueue selects the bounded raw/encoding queue capacity.
func WithWriteQueue(size int) Option {
	return func(config *Config) { config.WriteQueue = size }
}

// WithChunkRetry sets retry defaults for a Store whose own retry fields are zero.
func WithChunkRetry(attempts int, backoff time.Duration) Option {
	return func(config *Config) {
		config.ChunkAttempts, config.ChunkRetryBackoff = attempts, backoff
	}
}

// WithQuotaBytes limits logical file sizes; zero is unlimited.
func WithQuotaBytes(size int64) Option {
	return func(config *Config) { config.QuotaBytes = size }
}

// WithStatFSMode selects logical (the default) or physical capacity reporting.
// Core validates the mode; this setting does not change write admission.
func WithStatFSMode(mode string) Option {
	return func(config *Config) { config.StatFSMode = mode }
}

// WithSyncBackend requires file syncs in every export to wait for backend
// persistence. False permits local durability when a raw cache is configured.
func WithSyncBackend(enabled bool) Option {
	return func(config *Config) { config.SyncBackend = enabled }
}

// WithMetadataBackup opts in to automatic backend snapshots. A zero config
// selects the backup defaults; the metadata engine must support snapshots.
func WithMetadataBackup(backup MetadataBackupConfig) Option {
	return func(config *Config) {
		copy := backup
		config.MetadataBackup = &copy
	}
}

// WithPrivateLocalReclaim 显式允许后台回收本进程退休的固定块。
// 调用者需独占元数据及对象目录，所有内容变更都必须通过本地文件接口。
// 禁止共享池、外部对象发布、依赖原对象的物理快照和独立 Namespace 修改。
func WithPrivateLocalReclaim(enabled bool) Option {
	return func(config *Config) { config.PrivateLocalReclaim = enabled }
}

// WithoutMetadataBackup disables a previously configured backup scheduler.
func WithoutMetadataBackup() Option {
	return func(config *Config) { config.MetadataBackup = nil }
}

// WithHistory enables per-operation versions shared by all exports. Backend
// mode confirms every write remotely; journal mode follows the fsync boundary.
func WithHistory(history HistoryConfig) Option {
	return func(config *Config) { copy := history; config.History = &copy }
}

// WithoutHistory disables future recording; retained versions remain readable.
func WithoutHistory() Option {
	return func(config *Config) { config.History = nil }
}

// WithDirectoryPageSize bounds per-handle metadata pages for FUSE and Afero.
// Zero selects 256; the largest permitted page is 4096 entries.
func WithDirectoryPageSize(size int) Option {
	return func(config *Config) { config.DirectoryPageSize = size }
}
