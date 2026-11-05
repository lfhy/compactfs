package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/cache/reader"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

const diagnosticLogCapacity = 4096

// Stats is a cumulative snapshot of one mounted filesystem. Byte counters are
// logical bytes unless their name says stored or compressed; durations are in
// nanoseconds. The CLI turns these counters into rates for human output.
type Stats struct {
	MountPoint             string              `json:"mount_point"`
	PID                    int                 `json:"pid"`
	StartedAt              time.Time           `json:"started_at"`
	UpdatedAt              time.Time           `json:"updated_at"`
	UptimeNanos            int64               `json:"uptime_nanos"`
	CodecName              string              `json:"codec_name,omitempty"`
	MetadataEngine         string              `json:"metadata_engine"`
	HashAlgorithm          string              `json:"hash_algorithm"`
	CodecHealth            string              `json:"codec_health,omitempty"`
	CodecWorker            *codec.WorkerStatus `json:"codec_worker,omitempty"`
	SyncMode               string              `json:"sync_mode"`
	Writeback              *writer.Stats       `json:"writeback,omitempty"`
	WriteBufferBytes       int64               `json:"write_buffer_bytes"`
	WriteBufferPoolBytes   int64               `json:"write_buffer_pool_bytes"`
	WriteBufferAllocations int64               `json:"write_buffer_allocations"`
	WriteBufferReuses      int64               `json:"write_buffer_reuses"`
	WriteBufferZeroBytes   int64               `json:"write_buffer_zero_bytes"`
	RawPendingJobs         int64               `json:"raw_pending_jobs"`
	RawPendingBytes        int64               `json:"raw_pending_bytes"`
	RawErrors              int64               `json:"raw_errors"`
	RawRefill              *RawRefillStats     `json:"raw_refill,omitempty"`
	ReadCache              *reader.Stats       `json:"read_cache,omitempty"`
	MetadataBackup         *meta.BackupStats   `json:"metadata_backup,omitempty"`
	History                *HistoryIOStats     `json:"history,omitempty"`
	Memory                 MemoryStats         `json:"memory"`
	FuseMetadata           FuseMetadataStats   `json:"fuse_metadata"`

	FuseOperations    int64 `json:"fuse_operations"`
	ReadOperations    int64 `json:"read_operations"`
	ReadBytes         int64 `json:"read_bytes"`
	ReadNanos         int64 `json:"read_nanos"`
	WriteOperations   int64 `json:"write_operations"`
	WriteBytes        int64 `json:"write_bytes"`
	WriteNanos        int64 `json:"write_nanos"`
	FlushOperations   int64 `json:"flush_operations"`
	FlushNanos        int64 `json:"flush_nanos"`
	FsyncOperations   int64 `json:"fsync_operations"`
	FsyncNanos        int64 `json:"fsync_nanos"`
	ReleaseOperations int64 `json:"release_operations"`
	ReleaseNanos      int64 `json:"release_nanos"`

	QueueSubmittedJobs int64 `json:"queue_submitted_jobs"`
	QueueCompletedJobs int64 `json:"queue_completed_jobs"`
	QueuePendingJobs   int64 `json:"queue_pending_jobs"`
	QueuePendingBytes  int64 `json:"queue_pending_bytes"`
	QueueErrors        int64 `json:"queue_errors"`
	ChunkPutOperations int64 `json:"chunk_put_operations"`
	ChunkPutBytes      int64 `json:"chunk_put_bytes"`
	ChunkPutNanos      int64 `json:"chunk_put_nanos"`
	ChunkPutErrors     int64 `json:"chunk_put_errors"`

	PutOperations           int64 `json:"put_operations"`
	PutBytes                int64 `json:"put_bytes"`
	PutNanos                int64 `json:"put_nanos"`
	PutErrors               int64 `json:"put_errors"`
	EncodeOperations        int64 `json:"encode_operations"`
	EncodeBytes             int64 `json:"encode_bytes"`
	EncodeNanos             int64 `json:"encode_nanos"`
	EncodeErrors            int64 `json:"encode_errors"`
	EncodeBufferAllocations int64 `json:"encode_buffer_allocations"`
	EncodeBufferReuses      int64 `json:"encode_buffer_reuses"`
	EncodeBufferPoolBytes   int64 `json:"encode_buffer_pool_bytes"`
	BackendStatOperations   int64 `json:"backend_stat_operations"`
	BackendStatNanos        int64 `json:"backend_stat_nanos"`
	BackendStatErrors       int64 `json:"backend_stat_errors"`
	BackendPutOperations    int64 `json:"backend_put_operations"`
	BackendPutBytes         int64 `json:"backend_put_bytes"`
	BackendPutNanos         int64 `json:"backend_put_nanos"`
	BackendPutErrors        int64 `json:"backend_put_errors"`
	BackendImportOperations int64 `json:"backend_import_operations"`
	BackendImportBytes      int64 `json:"backend_import_bytes"`
	BackendImportNanos      int64 `json:"backend_import_nanos"`
	BackendImportFallbacks  int64 `json:"backend_import_fallbacks"`
	BackendRangeOperations  int64 `json:"backend_range_operations"`
	BackendRangeBytes       int64 `json:"backend_range_bytes"`
	BackendGetOperations    int64 `json:"backend_get_operations"`
	BackendGetBytes         int64 `json:"backend_get_bytes"`
	BackendGetNanos         int64 `json:"backend_get_nanos"`
	BackendGetErrors        int64 `json:"backend_get_errors"`
	CacheGetOperations      int64 `json:"cache_get_operations"`
	CacheGetBytes           int64 `json:"cache_get_bytes"`
	CacheGetNanos           int64 `json:"cache_get_nanos"`
	CacheGetErrors          int64 `json:"cache_get_errors"`
	CacheHits               int64 `json:"cache_hits"`
	CacheMisses             int64 `json:"cache_misses"`
	CachePutOperations      int64 `json:"cache_put_operations"`
	CachePutBytes           int64 `json:"cache_put_bytes"`
	CachePutNanos           int64 `json:"cache_put_nanos"`
	CachePutErrors          int64 `json:"cache_put_errors"`
	DecodeOperations        int64 `json:"decode_operations"`
	DecodeBytes             int64 `json:"decode_bytes"`
	DecodeNanos             int64 `json:"decode_nanos"`
	DecodeErrors            int64 `json:"decode_errors"`

	LastError   string    `json:"last_error,omitempty"`
	LastErrorAt time.Time `json:"last_error_at,omitempty"`
}

// MemoryStats distinguishes Go heap growth from the process RSS reported by
// the OS. It includes all Go packages in this daemon, not just metadata.
type MemoryStats struct {
	HeapAlloc    uint64 `json:"heap_alloc"`
	HeapObjects  uint64 `json:"heap_objects"`
	TotalAlloc   uint64 `json:"total_alloc"`
	NumGC        uint32 `json:"num_gc"`
	PauseTotalNS uint64 `json:"pause_total_ns"`
	StagedInodes int    `json:"staged_inodes"`
}

// LogEntry is one recent write-back or FUSE error event. The ring is kept in
// memory so diagnostics never turn a high-throughput mount into a synchronous
// log writer.
type LogEntry struct {
	Seq           uint64    `json:"seq"`
	Time          time.Time `json:"time"`
	Kind          string    `json:"kind"`
	Operation     string    `json:"operation"`
	Path          string    `json:"path,omitempty"`
	Inode         uint64    `json:"inode,omitempty"`
	Offset        int64     `json:"offset,omitempty"`
	Bytes         int64     `json:"bytes,omitempty"`
	DurationNanos int64     `json:"duration_nanos,omitempty"`
	Error         string    `json:"error,omitempty"`
}

// LogSnapshot is returned by the /logs endpoint. NextSeq is the cursor to use
// in a later request; it advances even when filters hide all returned events.
type LogSnapshot struct {
	Entries []LogEntry `json:"entries"`
	NextSeq uint64     `json:"next_seq"`
	Dropped uint64     `json:"dropped"`
}

type diagnostics struct {
	metadata          [6]atomic.Uint64
	fuseOperations    atomic.Int64
	readOperations    atomic.Int64
	readBytes         atomic.Int64
	readNanos         atomic.Int64
	writeOperations   atomic.Int64
	writeBytes        atomic.Int64
	writeNanos        atomic.Int64
	flushOperations   atomic.Int64
	flushNanos        atomic.Int64
	fsyncOperations   atomic.Int64
	fsyncNanos        atomic.Int64
	releaseOperations atomic.Int64
	releaseNanos      atomic.Int64

	queueSubmittedJobs atomic.Int64
	queueCompletedJobs atomic.Int64
	queuePendingJobs   atomic.Int64
	queuePendingBytes  atomic.Int64
	queueErrors        atomic.Int64
	chunkPutOperations atomic.Int64
	chunkPutBytes      atomic.Int64
	chunkPutNanos      atomic.Int64
	chunkPutErrors     atomic.Int64

	mu        sync.Mutex
	logs      []LogEntry
	nextSeq   uint64
	dropped   uint64
	lastErr   string
	lastErrAt time.Time
}

func newDiagnostics() *diagnostics {
	return &diagnostics{logs: make([]LogEntry, diagnosticLogCapacity), nextSeq: 1}
}

func (d *diagnostics) addLog(entry LogEntry) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	entry.Seq = d.nextSeq
	d.nextSeq++
	if entry.Time.IsZero() {
		entry.Time = time.Now().UTC()
	}
	if len(d.logs) == 0 {
		return
	}
	if entry.Seq > uint64(len(d.logs)) {
		d.dropped++
	}
	d.logs[(entry.Seq-1)%uint64(len(d.logs))] = entry
}

func (d *diagnostics) error(entry LogEntry, err error) {
	if d == nil || err == nil {
		return
	}
	entry.Error = err.Error()
	d.mu.Lock()
	d.lastErr = entry.Error
	d.lastErrAt = time.Now().UTC()
	d.mu.Unlock()
	d.addLog(entry)
}

func (d *diagnostics) logsSnapshot(after uint64, limit int, errorsOnly bool, pathFilter string) LogSnapshot {
	if d == nil {
		return LogSnapshot{Entries: []LogEntry{}}
	}
	if limit <= 0 {
		limit = 200
	}
	if limit > diagnosticLogCapacity {
		limit = diagnosticLogCapacity
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	last := d.nextSeq - 1
	if len(d.logs) == 0 {
		return LogSnapshot{Entries: []LogEntry{}, NextSeq: last, Dropped: d.dropped}
	}
	first := uint64(1)
	if last >= uint64(len(d.logs)) {
		first = last - uint64(len(d.logs)) + 1
	}
	start := after + 1
	if after == 0 {
		start = first
		if last+1 > uint64(limit) {
			start = last - uint64(limit) + 1
		}
	}
	if start < first {
		start = first
	}
	result := make([]LogEntry, 0, limit)
	for seq := start; seq <= last && len(result) < limit; seq++ {
		entry := d.logs[(seq-1)%uint64(len(d.logs))]
		if entry.Seq != seq {
			continue
		}
		if errorsOnly && entry.Error == "" {
			continue
		}
		if pathFilter != "" && !strings.Contains(entry.Path, pathFilter) {
			continue
		}
		result = append(result, entry)
	}
	return LogSnapshot{Entries: result, NextSeq: last, Dropped: d.dropped}
}

// StatsSnapshot returns counters without draining the writeback queues.
func (f *FileSystem) StatsSnapshot() Stats {
	if f == nil {
		return Stats{}
	}
	now := time.Now().UTC()
	started := f.startedAt
	if started.IsZero() {
		started = now
	}
	d := f.diag
	var store chunk.Metrics
	if f.chunks != nil {
		store = f.chunks.Metrics()
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	f.stagedMu.Lock()
	stagedInodes := len(f.stagedFiles)
	f.stagedMu.Unlock()
	stats := Stats{
		Memory: MemoryStats{HeapAlloc: memory.HeapAlloc, HeapObjects: memory.HeapObjects,
			TotalAlloc: memory.TotalAlloc, NumGC: memory.NumGC, PauseTotalNS: memory.PauseTotalNs,
			StagedInodes: stagedInodes},
		MountPoint: f.mountPoint, PID: os.Getpid(), StartedAt: started, UpdatedAt: now,
		HashAlgorithm: chunk.HashAlgorithm,
		UptimeNanos:   now.Sub(started).Nanoseconds(),
		PutOperations: store.PutOps, PutBytes: store.PutBytes, PutNanos: store.PutNanos, PutErrors: store.PutErrors,
		EncodeOperations: store.EncodeOps, EncodeBytes: store.EncodeBytes, EncodeNanos: store.EncodeNanos, EncodeErrors: store.EncodeErrors,
		EncodeBufferAllocations: store.EncodeBufferAllocations, EncodeBufferReuses: store.EncodeBufferReuses, EncodeBufferPoolBytes: store.EncodeBufferPoolBytes,
		BackendStatOperations: store.BackendStatOps, BackendStatNanos: store.BackendStatNanos, BackendStatErrors: store.BackendStatErrors,
		BackendPutOperations: store.BackendPutOps, BackendPutBytes: store.BackendPutBytes, BackendPutNanos: store.BackendPutNanos, BackendPutErrors: store.BackendPutErrors,
		BackendImportOperations: store.BackendImportOps, BackendImportBytes: store.BackendImportBytes, BackendImportNanos: store.BackendImportNanos, BackendImportFallbacks: store.BackendImportFallbacks,
		BackendRangeOperations: store.BackendRangeOps, BackendRangeBytes: store.BackendRangeBytes,
		BackendGetOperations: store.BackendGetOps, BackendGetBytes: store.BackendGetBytes, BackendGetNanos: store.BackendGetNanos, BackendGetErrors: store.BackendGetErrors,
		CacheGetOperations: store.CacheGetOps, CacheGetBytes: store.CacheGetBytes, CacheGetNanos: store.CacheGetNanos, CacheGetErrors: store.CacheGetErrors,
		CacheHits: store.CacheHits, CacheMisses: store.CacheMisses,
		CachePutOperations: store.CachePutOps, CachePutBytes: store.CachePutBytes, CachePutNanos: store.CachePutNanos, CachePutErrors: store.CachePutErrors,
		DecodeOperations: store.DecodeOps, DecodeBytes: store.DecodeBytes, DecodeNanos: store.DecodeNanos, DecodeErrors: store.DecodeErrors,
	}
	if f.namespace != nil {
		stats.MetadataEngine = meta.EngineName(f.namespace.Store().Engine)
	}
	if f.chunks != nil && f.chunks.Codec != nil {
		stats.CodecName = f.chunks.Codec.Name()
		if health, ok := f.chunks.Codec.(interface{ Health() error }); ok {
			if err := health.Health(); err != nil {
				stats.CodecHealth = err.Error()
			} else {
				stats.CodecHealth = "ok"
			}
		}
		if remote, ok := f.chunks.Codec.(interface{ WorkerStatus() codec.WorkerStatus }); ok {
			status := remote.WorkerStatus()
			stats.CodecWorker = &status
		}
	}
	stats.SyncMode = "backend"
	stats.History = f.historyIOStats()
	stats.RawPendingJobs = f.rawPendingJobs.Load()
	stats.RawPendingBytes = f.rawPendingBytes.Load()
	stats.RawErrors = f.rawErrors.Load()
	if f.backup != nil {
		backup := f.backup.Stats()
		stats.MetadataBackup = &backup
	}
	if f.rawRefill != nil {
		r := f.rawRefill.snapshot()
		stats.RawRefill = &r
	}
	if f.decoded != nil {
		read := f.decoded.Snapshot()
		stats.ReadCache = &read
	}
	if f.staging != nil {
		stats.WriteBufferBytes = f.stagedBuffers.Load() * int64(f.splitter.Size)
		stats.WriteBufferPoolBytes = f.rawBuffers.retainedBytes()
		stats.WriteBufferAllocations = f.rawBuffers.allocations.Load()
		stats.WriteBufferReuses = f.rawBuffers.reuses.Load()
		stats.WriteBufferZeroBytes = f.rawBuffers.zeroedBytes.Load()
		state := f.staging.Stats()
		stats.Writeback = &state
		if !f.syncBackend {
			stats.SyncMode = "local"
		}
	}
	if d == nil {
		return stats
	}
	stats.FuseMetadata = FuseMetadataStats{
		LookupRequests: d.metadata[0].Load(), GetattrRequests: d.metadata[1].Load(),
		OpenDirRequests: d.metadata[2].Load(), ReadDirRequests: d.metadata[3].Load(),
		ReadDirPlusRequests: d.metadata[4].Load(), GetXattrRequests: d.metadata[5].Load(),
	}
	stats.FuseOperations = d.fuseOperations.Load()
	stats.ReadOperations = d.readOperations.Load()
	stats.ReadBytes = d.readBytes.Load()
	stats.ReadNanos = d.readNanos.Load()
	stats.WriteOperations = d.writeOperations.Load()
	stats.WriteBytes = d.writeBytes.Load()
	stats.WriteNanos = d.writeNanos.Load()
	stats.FlushOperations = d.flushOperations.Load()
	stats.FlushNanos = d.flushNanos.Load()
	stats.FsyncOperations = d.fsyncOperations.Load()
	stats.FsyncNanos = d.fsyncNanos.Load()
	stats.ReleaseOperations = d.releaseOperations.Load()
	stats.ReleaseNanos = d.releaseNanos.Load()
	stats.QueueSubmittedJobs = d.queueSubmittedJobs.Load()
	stats.QueueCompletedJobs = d.queueCompletedJobs.Load()
	stats.QueuePendingJobs = d.queuePendingJobs.Load()
	stats.QueuePendingBytes = d.queuePendingBytes.Load()
	stats.QueueErrors = d.queueErrors.Load()
	stats.ChunkPutOperations = d.chunkPutOperations.Load()
	stats.ChunkPutBytes = d.chunkPutBytes.Load()
	stats.ChunkPutNanos = d.chunkPutNanos.Load()
	stats.ChunkPutErrors = d.chunkPutErrors.Load()
	d.mu.Lock()
	stats.LastError = d.lastErr
	stats.LastErrorAt = d.lastErrAt
	d.mu.Unlock()
	return stats
}

// Logs returns recent events after a cursor. A zero cursor returns the tail.
func (f *FileSystem) Logs(after uint64, limit int, errorsOnly bool, pathFilter string) LogSnapshot {
	if f == nil {
		return LogSnapshot{Entries: []LogEntry{}}
	}
	return f.diag.logsSnapshot(after, limit, errorsOnly, pathFilter)
}

func (f *FileSystem) recordHandleError(operation string, h *Handle, err error) {
	if f == nil || f.diag == nil || err == nil {
		return
	}
	entry := LogEntry{Kind: "fuse", Operation: operation}
	if h != nil {
		entry.Inode = h.inode
		entry.Path = h.name
	}
	f.diag.error(entry, err)
}

// ControlSocketPath returns the per-mount diagnostics socket used by the CLI.
// A hash avoids Unix socket path length limits and keeps separate mounts
// independent even when their mountpoint names are similar.
func ControlSocketPath(mountpoint string) (string, error) {
	if strings.TrimSpace(mountpoint) == "" {
		return "", errors.New("mountpoint is empty")
	}
	abs, err := filepath.Abs(mountpoint)
	if err != nil {
		return "", fmt.Errorf("resolve mountpoint: %w", err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("find user home: %w", err)
	}
	digest := sha256.Sum256([]byte(filepath.Clean(abs)))
	path := filepath.Join(home, ".compactfs", "run", "c-"+hex.EncodeToString(digest[:12])+".sock")
	// AF_UNIX paths are limited to roughly 108 bytes on Linux. Temporary HOME
	// directories used by tests and service managers can already be long, so
	// keep the normal path under ~/.compactfs but fall back to /tmp when it
	// cannot fit.
	if len(path) >= 108 {
		path = filepath.Join(os.TempDir(), "compactfs-"+hex.EncodeToString(digest[:12])+".sock")
	}
	return path, nil
}

type controlServer struct {
	path     string
	listener net.Listener
	server   *http.Server
}

// StartDiagnostics exposes the shared storage diagnostics without mounting
// FUSE. Use the same path with compactfs stat/log/sync. Close stops the server.
func (f *FileSystem) StartDiagnostics(path string) error {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	f.mountPoint = filepath.Clean(absolute)
	f.startedAt = time.Now().UTC()
	return f.startControl(path)
}

func (f *FileSystem) startControl(mountpoint string) error {
	f.controlMu.Lock()
	defer f.controlMu.Unlock()
	path, err := ControlSocketPath(mountpoint)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create diagnostics directory: %w", err)
	}
	if info, statErr := os.Stat(path); statErr == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("diagnostics socket path is not a socket: %s", path)
		}
		if conn, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond); dialErr == nil {
			_ = conn.Close()
			return fmt.Errorf("diagnostics socket is already in use: %s", path)
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove stale diagnostics socket: %w", err)
		}
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return fmt.Errorf("listen diagnostics socket: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(path)
		return fmt.Errorf("protect diagnostics socket: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/stats", f.serveStats)
	mux.HandleFunc("/logs", f.serveLogs)
	mux.HandleFunc("/goroutines", f.serveGoroutines)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/sync", f.serveSync)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	f.control = &controlServer{path: path, listener: listener, server: server}
	go func() {
		_ = server.Serve(listener)
	}()
	return nil
}

func (f *FileSystem) stopControl() {
	if f == nil {
		return
	}
	f.controlMu.Lock()
	if f.control == nil {
		f.controlMu.Unlock()
		return
	}
	control := f.control
	f.control = nil
	f.controlMu.Unlock()
	ctx, cancel := contextWithTimeout(2 * time.Second)
	defer cancel()
	_ = control.server.Shutdown(ctx)
	_ = control.listener.Close()
	_ = os.Remove(control.path)
}

func contextWithTimeout(timeout time.Duration) (context.Context, context.CancelFunc) {
	// Kept in this small helper so the diagnostics file has one obvious place
	// where the control endpoint's shutdown deadline is defined.
	return context.WithTimeout(context.Background(), timeout)
}

func (f *FileSystem) serveStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, f.StatsSnapshot())
}

func (f *FileSystem) serveSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if err := f.Sync(r.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, f.StatsSnapshot())
}

func (f *FileSystem) serveLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	after, _ := strconv.ParseUint(query.Get("after"), 10, 64)
	limit, _ := strconv.Atoi(query.Get("limit"))
	if limit == 0 {
		limit = 200
	}
	errorsOnly := query.Get("errors") == "1" || strings.EqualFold(query.Get("errors"), "true")
	writeJSON(w, f.Logs(after, limit, errorsOnly, query.Get("path")))
}

func (f *FileSystem) serveGoroutines(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	buffer := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buffer, true)
		if n < len(buffer) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write(buffer[:n])
			return
		}
		buffer = make([]byte, len(buffer)*2)
	}
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		return
	}
}

// FuseMetadataStats counts requests delivered by go-fuse to the protocol adapter.
// Internal LOOKUPs used to populate READDIRPLUS are not counted as independent
// kernel LOOKUPs. Other exports leave these protocol-specific counters at zero.
type FuseMetadataStats struct {
	LookupRequests      uint64 `json:"lookup_requests"`
	GetattrRequests     uint64 `json:"getattr_requests"`
	OpenDirRequests     uint64 `json:"opendir_requests"`
	ReadDirRequests     uint64 `json:"readdir_requests"`
	ReadDirPlusRequests uint64 `json:"readdirplus_requests"`
	GetXattrRequests    uint64 `json:"getxattr_requests"`
}

// RecordFuseMetadata counts one supported metadata callback without per-name
// allocations or logging. Calls handled inside go-fuse itself are not included.
func (f *FileSystem) RecordFuseMetadata(operation string) {
	if f == nil || f.diag == nil {
		return
	}
	var index int
	switch operation {
	case "lookup":
		index = 0
	case "getattr":
		index = 1
	case "opendir":
		index = 2
	case "readdir":
		index = 3
	case "readdirplus":
		index = 4
	case "getxattr":
		index = 5
	default:
		return
	}
	f.diag.metadata[index].Add(1)
}
