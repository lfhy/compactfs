// Package option defines storage settings shared by all compactfs exports.
// Apply them when constructing core.FileSystem, then pass that engine to FUSE,
// Afero or blk. Options never reconfigure an engine that is already running.
package option

import (
	"context"
	"net/http"
	"time"

	"github.com/lfhy/compactfs/fs/cache"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// RemoteConfig selects the authoritative server when opening storage through
// clusterfs.Open. It is shared by FUSE, Afero and blk; no client namespace or
// local storage workers are started. CredentialsFile is a role-scoped JSON
// identity; explicit fields take precedence. Server may override its URL.
type RemoteConfig struct {
	// NamespaceID asserts the authenticated namespace; it cannot select another one.
	NamespaceID                                     string
	Server, CredentialsFile                         string
	DataRoute                                       string
	ClusterID, NodeID, AccessKeyID, SecretAccessKey string
	HTTPClient                                      *http.Client
	// Consistency is normalized by files.Dial. Empty mode is strict.
	Consistency ConsistencyConfig
	// MetadataCache is an explicit bounded-staleness client cache. Nil keeps
	// each metadata read on the authoritative server's normal admission path.
	MetadataCache *MetadataCacheConfig
	// WholeFileCoalesce opts a remote client into bounded aggregation of
	// concurrent scalar whole-file close calls onto the server's already
	// proven K-file batch protocol. Nil keeps the scalar lane. It never
	// changes the wire, volume format or durable_closed boundary.
	WholeFileCoalesce *WholeFileCoalesceConfig
}

// WholeFileCoalesceConfig bounds the opt-in per-Client aggregation lane.
// Window is how long the first waiting call may collect peers (1ns..25ms);
// MaxItems is the K-file group cap (2..8). Optional makes a missing server
// capability a silent scalar fallback instead of a failed Open; explicit
// strict clients set it false. It never changes the wire or durability edge.
type WholeFileCoalesceConfig struct {
	Window   time.Duration
	MaxItems int
	Optional bool
}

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

// HistoryConfig bounds optional PRE-operation versions. Mode="backend" (the
// default) synchronizes every write to backend. Mode="journal" appends local
// byte deltas, follows the ordinary fsync boundary, and requires Staging.
// JournalBytes bounds its local log separately from the raw cache (64 MiB by
// default). Nil Config.History leaves the original asynchronous path unchanged.
type HistoryConfig struct {
	MaxVersions  int
	MaxAge       time.Duration
	MaxBytes     int64
	Mode         string
	JournalBytes int64
	// JournalCodec is minlz (default) or raw. This only encodes local log
	// records; the selected backend chunk algorithm remains independent.
	JournalCodec string
}

func (h HistoryConfig) Normalize() (meta.HistoryRetention, error) {
	return (meta.HistoryRetention{MaxVersions: h.MaxVersions, MaxAge: h.MaxAge, MaxBytes: h.MaxBytes}).Normalize()
}

// Config is the shared storage configuration, independent of export protocol.
// The caller owns injected resources and must close the engine before them.
// Core supplies defaults and validates the final configuration before use.
type Config struct {
	Remote    *RemoteConfig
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
	// PrivateLocalReclaim 只适用于由调用者独占的本地目录；禁止保留外部元数据快照或直接改变命名空间。
	PrivateLocalReclaim bool
	ChunkSize           int
	// Chunking controls backend subdivision; raw cache windows stay ChunkSize.
	// The zero value keeps fixed chunks; FastCDC is explicitly enabled.
	Chunking chunk.ChunkingOptions

	// DirectoryPageSize bounds attributes retained per directory handle. Zero
	// selects meta.DefaultDirectoryPageSize; the maximum is meta.MaxDirectoryPageSize.
	DirectoryPageSize int
	Workers           int
	// ChunkAdmission optionally shares a process-wide background chunk budget.
	// Each accepted task must release its permit, including on failure.
	ChunkAdmission    func(context.Context) (func(), error)
	WriteQueue        int
	ChunkAttempts     int
	ChunkRetryBackoff time.Duration
	// Read controls decoded backend caching and sequential read ahead. Nil
	// selects bounded defaults, independently of the optional SSD cache.
	Read *ReadConfig
	// QuotaBytes limits the sum of logical file sizes in the namespace. Zero is
	// unlimited; compressed backend bytes are reported separately by quota.
	QuotaBytes int64
	// StatFSMode selects capacity accounting: logical (the default) reports
	// namespace usage, while physical reports the backend's filesystem pools.
	// This only changes reporting; it does not change quota admission.
	StatFSMode string
	// MetadataBackup enables periodic standalone metadata snapshots in Backend.
	// Nil leaves scheduling to the embedding application.
	MetadataBackup *MetadataBackupConfig
	History        *HistoryConfig
}
