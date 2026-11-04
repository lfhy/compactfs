// Package option defines storage settings shared by all compactfs exports.
// Apply them when constructing core.FileSystem, then pass that engine to FUSE,
// Afero or blk. Options never reconfigure an engine that is already running.
package option

import (
	"time"

	"github.com/lfhy/compactfs/fs/cache"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// ReadConfig controls decoded caching and raw SSD refill. Nil in Config
// selects 128 MiB, four concurrent loads and four chunks of sequential read
// ahead. CacheBytes=0 disables this cache and read ahead. Ahead=0 disables only
// read ahead. The byte limit includes cached data and reserved raw load bytes;
// callers can retain returned slices until their read replies complete.
type ReadConfig struct {
	CacheBytes int64
	Workers    int
	Ahead      int
	// RawRefill asynchronously retains decoded backend data in the optional
	// raw SSD cache. Nil Config.Read enables it; explicit ReadConfig opts in.
	RawRefill bool
}

// MetadataBackupConfig enables standalone binary metadata backups in Backend.
// Zero values select a five-minute interval, ten-minute timeout, seven retained
// images, the metadata/backups prefix and the system temporary directory.
type MetadataBackupConfig struct {
	Interval  time.Duration
	Timeout   time.Duration
	Retention int
	Prefix    string
	TempDir   string
}

// HistoryConfig bounds optional PRE-operation versions. Enabling history
// strengthens each mutating write to backend persistence. Zero values select
// meta's bounded defaults; nil Config.History leaves the async path unchanged.
type HistoryConfig = meta.HistoryRetention

// Config is the shared storage configuration, independent of export protocol.
// The caller owns injected resources and must close the engine before them.
// Core supplies defaults and validates the final configuration before use.
type Config struct {
	Namespace *meta.Namespace
	// Metadata selects a native database opened and owned by core. Use either
	// Metadata or an injected Namespace, never both. Nil does not open a DB.
	Metadata *meta.Options
	Chunks   *chunk.Store
	Cache    *cache.Cache
	Staging  *writer.Store
	// SyncBackend sets the minimum file-sync durability for every export.
	// With Staging and false, sync may stop at recoverable local storage.
	// An individual sync request may strengthen this boundary, never weaken it.
	SyncBackend bool
	ChunkSize   int
	// Chunking controls backend subdivision; raw cache windows stay ChunkSize.
	// The zero value keeps fixed chunks; FastCDC is explicitly enabled.
	Chunking chunk.ChunkingOptions

	// DirectoryPageSize bounds attributes retained per directory handle. Zero
	// selects meta.DefaultDirectoryPageSize; the maximum is meta.MaxDirectoryPageSize.
	DirectoryPageSize int
	Workers           int
	WriteQueue        int
	ChunkAttempts     int
	ChunkRetryBackoff time.Duration
	// Read controls decoded backend caching and sequential read ahead. Nil
	// selects bounded defaults, independently of the optional SSD cache.
	Read *ReadConfig
	// QuotaBytes limits the sum of logical file sizes in the namespace. Zero is
	// unlimited; compressed backend bytes are reported separately by quota.
	QuotaBytes int64
	// MetadataBackup enables periodic standalone metadata snapshots in Backend.
	// Nil leaves scheduling to the embedding application.
	MetadataBackup *MetadataBackupConfig
	History        *HistoryConfig
}
