package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// Budget is the parsed process resource envelope used to allocate namespace
// reservations. Profile retains the CLI spelling and all unrelated options.
type Budget struct {
	Disk, Raw, Read, Quota, ChunkBytes int64
	Workers                            int
	Cache, Writeback                   bool
}

// Budget parses resource settings only when namespace resource allocation needs them.
func (p *Profile) Budget() (Budget, error) {
	var b Budget
	var err error
	for _, value := range []struct {
		text   string
		target *int64
	}{
		{p.cacheBytesText, &b.Disk}, {p.readCacheText, &b.Read}, {p.quotaText, &b.Quota},
	} {
		if *value.target, err = conf.ParseBytes(value.text); err != nil {
			return b, err
		}
	}
	if b.Raw, err = conf.ParseBytes(p.writebackBytesText); err != nil || b.Raw < 0 {
		return b, fmt.Errorf("invalid global raw cache budget %q", p.writebackBytesText)
	}
	b.Workers, b.Cache, b.Writeback = p.workers, p.cacheRoot != "", p.writebackEnabled
	if b.Cache && b.Writeback {
		if b.ChunkBytes, err = p.ChunkSize(); err != nil || b.ChunkBytes <= 0 {
			return b, fmt.Errorf("invalid chunk size for namespace raw budgets %q", p.chunkSizeText)
		}
	}
	return b, nil
}

// NamespaceConfig supplies borrowed resources owned by the enclosing Meta
// process. The namespace runtime owns neither the shared native engine nor its
// external writer lock; its Close still drains its own core and codec.
type NamespaceConfig struct {
	ID                string
	Backend           backend.Backend
	Metadata          meta.Engine
	Budget            *Budget
	Admission         func(context.Context) (func(), error)
	CoordinatedBackup bool
}

// ForNamespace derives a view that borrows the enclosing process resources.
func (p *Profile) ForNamespace(n NamespaceConfig) *Profile {
	clone := *p
	clone.namespaceID, clone.injectBackend, clone.injectMetadata = n.ID, n.Backend, n.Metadata
	clone.injectMetadataLocked, clone.chunkAdmission = true, n.Admission
	if n.Budget != nil {
		b := n.Budget
		clone.quotaText, clone.cacheBytesText = fmt.Sprint(b.Quota), fmt.Sprint(b.Disk)
		clone.writebackBytesText, clone.readCacheText, clone.workers = fmt.Sprint(b.Raw), fmt.Sprint(b.Read), b.Workers
	}
	if n.CoordinatedBackup {
		clone.metadataBackup = false
	}
	if n.ID != "" {
		clone.metadataPath += ".namespace-" + n.ID
		if clone.cacheRoot != "" {
			clone.cacheRoot = filepath.Join(clone.cacheRoot+".namespaces", n.ID)
		}
	}
	return &clone
}

// Workers returns the configured process worker count; zero selects the runtime default.
func (p *Profile) Workers() int { return p.workers }

func (p *Profile) MetadataPath() string { return p.metadataPath }
func (p *Profile) MetadataOptions() (meta.Options, error) {
	return p.MetadataSelection.Options(p.metadataPath)
}
func (p *Profile) ChunkSize() (int64, error) { return conf.ParseBytes(p.chunkSizeText) }
func (p *Profile) CodecName() string         { return p.codecName }
func (p *Profile) NamespaceID() string       { return p.namespaceID }

// WithoutMetadataBackup reserves snapshots for the enclosing coordinated
// capture, while preserving every other parsed setting.
func (p *Profile) WithoutMetadataBackup() *Profile {
	clone := *p
	clone.metadataBackup = false
	return &clone
}

func (p *Profile) LocalCodec(name string) (codec.Codec, func() error, error) {
	clone := *p
	clone.codecName = name
	return localCodec(&clone)
}

type RemoteConfig struct {
	Server, Credentials, DataRoute string
	Consistency                    option.ConsistencyConfig
	WholeFileCoalesce              *option.WholeFileCoalesceConfig
}

func (p *Profile) Remote() RemoteConfig {
	coalesce, _ := p.RemoteWholeFileCoalesce()
	return RemoteConfig{Server: p.remoteServer, Credentials: p.remoteCredentials, DataRoute: p.remoteDataRoute, Consistency: option.ConsistencyConfig{Mode: option.ConsistencyMode(p.remoteConsistency), HomeEpoch: p.remoteHomeEpoch, MinSeq: p.remoteMinSeq}, WholeFileCoalesce: coalesce}
}

// RemoteWholeFileCoalesce validates the bounded scalar whole-file aggregation
// lane. Remote exports default to the "auto" 25µs window; "off" preserves the
// scalar lane explicitly. "on" requires the same window/max bounds. Local
// profiles never install this remote-only policy.
func (p *Profile) RemoteWholeFileCoalesce() (*option.WholeFileCoalesceConfig, error) {
	mode := strings.ToLower(strings.TrimSpace(p.remoteWholeFileMode))
	if !p.allowRemote {
		if mode == "" {
			mode = "off"
		}
		if mode != "off" || p.remoteWholeFileWindow != 0 {
			return nil, errors.New("client-whole-file-coalesce 仅用于远程 mount/blk")
		}
		return nil, nil
	}
	if mode == "" {
		mode = "auto"
	}
	if mode != "auto" && mode != "on" && mode != "off" {
		return nil, errors.New("client-whole-file-coalesce 必须为 auto、on 或 off")
	}
	if p.remoteWholeFileWindow < 0 || p.remoteWholeFileWindow > 25*time.Millisecond {
		return nil, errors.New("client-whole-file-coalesce-window 必须在 0..25ms")
	}
	if mode == "off" {
		return nil, nil
	}
	if p.remoteServer == "" && p.remoteCredentials == "" {
		// A local mount keeps the scalar lane. Only an explicit request is a
		// configuration error here; the auto default never installs a policy
		// without a remote endpoint.
		if p.remoteWholeFileWindow != 0 || mode == "on" {
			return nil, errors.New("client-whole-file-coalesce 仅用于远程 mount/blk")
		}
		return nil, nil
	}
	window := p.remoteWholeFileWindow
	if window == 0 {
		window = 25 * time.Microsecond
	}
	if p.remoteWholeFileMax < 2 || p.remoteWholeFileMax > 8 {
		return nil, errors.New("client-whole-file-coalesce-max 必须在 2..8")
	}
	return &option.WholeFileCoalesceConfig{Window: window, MaxItems: p.remoteWholeFileMax, Optional: mode == "auto"}, nil
}

// RemoteConsistency validates the authority policy before a remote open.
func (p *Profile) RemoteConsistency() (option.ConsistencyConfig, error) {
	return (option.ConsistencyConfig{Mode: option.ConsistencyMode(p.remoteConsistency), HomeEpoch: p.remoteHomeEpoch, MinSeq: p.remoteMinSeq}).Normalize()
}

// CodecConfig is the execution configuration used by standalone compute nodes.
// It does not expose mount, cache, backend or daemon command options.
type CodecConfig struct {
	Name, WorkerMode, WorkerSocket, WorkerBinary string
	WorkerProcs, Concurrency                     int
	Timeout                                      time.Duration
	MaxChunk                                     string
	GzipLevel, ZstdLevel                         int
	FPGAUser, FPGAH2C, FPGAC2H                   string
	FPGACores                                    int
	OpenGuard                                    func() error
}

// NewCodecProfile binds standalone codec execution without mount or backend settings.
func NewCodecProfile(c CodecConfig) *Profile {
	return &Profile{codecName: c.Name, workerMode: c.WorkerMode, workerSocket: conf.ExpandUser(c.WorkerSocket), workerBinary: conf.ExpandUser(c.WorkerBinary), workerProcs: c.WorkerProcs, workerConcurrency: c.Concurrency, workerTimeout: c.Timeout, workerMaxChunk: c.MaxChunk, chunkSizeText: c.MaxChunk, gzipLevel: c.GzipLevel, zstdLevel: c.ZstdLevel, fpgaUserDevice: c.FPGAUser, fpgaH2CDevice: c.FPGAH2C, fpgaC2HDevice: c.FPGAC2H, fpgaCores: c.FPGACores, fpgaOpenGuard: c.OpenGuard, prediction: PredictionOptions{mode: "none", sampleSize: "128KiB", ratio: .9, entropy: 7.5}}
}

// Profile is one parsed invocation. CLI fields remain private; namespace
// runtimes derive isolated borrowed views through ForNamespace.
type Profile struct {
	namespaceID           string // server-owned storage scope; never a client selector
	allowRemote           bool
	remoteServer          string
	remoteDataRoute       string
	remoteCredentials     string
	remoteConsistency     string
	remoteHomeEpoch       string
	remoteMinSeq          uint64
	remoteMetadataTTL     time.Duration
	remoteMetadataEntries int
	remoteMetadataBytes   string
	remoteWholeFileWindow time.Duration
	remoteWholeFileMax    int
	remoteWholeFileMode   string
	injectBackend         backend.Backend
	chunkAdmission        func(context.Context) (func(), error)
	injectMetadata        meta.Engine
	injectMetadataLocked  bool // outer owner holds metadata lock through runtime.Close

	BackendConfig
	MetadataSelection
	FUSEConfig
	requireNewVolume, requireExistingVolume bool
	metadataPath                            string
	cacheRoot                               string
	cacheBytesText                          string
	writebackEnabled                        bool
	writebackBytesText                      string
	syncMode                                string
	codecName                               string
	zstdLevel                               int
	gzipLevel                               int
	chunkSizeText                           string
	chunkingMode                            string
	chunkMinText                            string
	chunkAvgText                            string
	chunkMaxText                            string
	directoryPageSize                       int
	statFSMode                              string
	metadataBackup                          bool
	backupInterval                          time.Duration
	backupTimeout                           time.Duration
	backupRetention                         int
	backupPrefix                            string
	historyEnabled                          bool
	historyVersions                         int
	historyAge                              time.Duration
	historyBytesText                        string
	historyMode                             string
	historyJournalBytes                     string
	historyJournalCodec                     string
	newVolume                               bool
	workers                                 int
	writeQueue                              int
	readCacheText                           string
	readWorkers                             int
	readRawRefill                           bool
	readAhead                               int
	chunkAttempts                           int
	retryBackoff                            time.Duration
	quotaText                               string
	fpgaUserDevice                          string
	fpgaH2CDevice                           string
	fpgaC2HDevice                           string
	fpgaCores                               int
	fpgaOpenGuard                           func() error
	workerMode                              string
	workerSocket                            string
	workerBinary                            string
	workerProcs                             int
	workerConcurrency                       int
	workerTimeout                           time.Duration
	workerMaxChunk                          string
	prediction                              PredictionOptions
}

// MaintenancePolicy selects the existing offline normalization and history behavior.
type MaintenancePolicy struct{ RequireExisting, History bool }

// ForMaintenance clones a profile for offline CPU/raw access without a backup scheduler.
// Callers retain their original validation order before or after this policy change.
func (p *Profile) ForMaintenance(policy MaintenancePolicy) *Profile {
	c := *p
	c.codecName, c.workerMode, c.metadataBackup = "none", "local", false
	if policy.RequireExisting {
		c.requireExistingVolume = true
	}
	if policy.History {
		c.historyEnabled = true
	}
	return &c
}

// ForNewVolume requires creation under the writer lock without changing the input profile.
func (p *Profile) ForNewVolume() *Profile { c := *p; c.requireNewVolume = true; return &c }

// LocalSettings contains the storage paths and sync policy needed by offline commands.
type LocalSettings struct{ CachePath, SyncMode, HistoryMode string }

// Settings returns parsed local paths and sync policy without additional validation.
func (p *Profile) Settings() LocalSettings {
	return LocalSettings{p.cacheRoot, p.syncMode, p.historyMode}
}

// BackupOptions returns the backup policy for an already validated profile.
func (p *Profile) BackupOptions() option.MetadataBackupConfig {
	return option.MetadataBackupConfig{Interval: p.backupInterval, Timeout: p.backupTimeout, Prefix: p.backupPrefix, Retention: p.backupRetention}
}
