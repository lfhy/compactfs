// Package core implements the shared file storage engine used by protocol exports.
package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/cache"
	"github.com/lfhy/compactfs/fs/cache/reader"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/fs/quota"
	"github.com/lfhy/compactfs/utils"
)

// Config is the protocol-independent storage configuration from fs/option.
type Config = option.Config

// ReadConfig configures the shared decoded cache and raw refill.
type ReadConfig = option.ReadConfig

// MetadataBackupConfig configures shared automatic backend snapshots.
type MetadataBackupConfig = option.MetadataBackupConfig

type HistoryConfig = option.HistoryConfig

// FileSystem is a persistent chunk-backed namespace shared by file and block exports.
type FileSystem struct {
	// 可选的私有卷回收任务由文件系统启动和等待。
	reclaim *localReclaimer
	// 每卷最多借存一个已发布尾块，读路径不访问此槽。
	tail              atomic.Pointer[appendTail]
	directoryPageSize int
	statFSMode        string
	namespace         *meta.Namespace
	chunks            *chunk.Store
	cache             *cache.Cache
	splitter          chunk.Splitter
	format            fsformat.Volume

	pool              *utils.Pool
	quota             *quota.State
	quotaSync         sync.RWMutex // create admission through publication versus full reconciliation
	diag              *diagnostics
	startedAt         time.Time
	staging           *writer.Store
	syncBackend       bool
	stagedQueue       *stagedQueue
	stagedMu          sync.RWMutex
	stagedFiles       map[uint64]*stagedFile
	openMu            sync.Mutex
	openHandles       map[uint64]*Handle
	openHandleCount   atomic.Int64   // mirrors openHandles for closed-file lookups
	topologyMu        sync.RWMutex   // Open registration versus final inode removal
	metadataRefs      map[uint64]int // guarded by topologyMu
	orphansPending    atomic.Bool
	orphanMu          sync.Mutex
	orphanCancel      context.CancelFunc
	orphanWake        chan struct{}
	orphanDone        chan struct{}
	orphanClosing     bool
	retireMu          sync.Mutex
	retired           []string
	stagedBufferLimit int64
	stagedBuffers     atomic.Int64
	stagedMutable     atomic.Int64
	rawPendingJobs    atomic.Int64
	rawPendingBytes   atomic.Int64
	rawLastActivity   atomic.Int64 // UnixNano of the most recent raw foreground write/admission/completion
	// foregroundWrites counts active foreground raw admission and optional
	// export body-transfer hints. The staged queue uses this only as a local
	// scheduling hint so background encoding does not compete with active raw
	// mutation. It must not cover a history caller's subsequent synchronous
	// flush, or it would form a wait-for-compaction cycle. It is deliberately
	// separate from rawPendingJobs, and the cache pressure escape hatch remains
	// authoritative.
	foregroundWrites atomic.Int64
	rawErrors        atomic.Int64
	rawBuffers       *rawBufferPool
	rawRefill        *rawRefiller
	decoded          *reader.Cache
	borrowedReads    readBorrowBudget
	readAhead        int
	backup           *meta.BackupService
	history          *historyState
	ownedMetadata    meta.Engine
	closeOnce        sync.Once
	closeErr         error

	// A closed-file metadata mutation excludes first Open on the same shard.
	// Keep this separate from openMu/topologyMu: engine admission may block,
	// while readers and opens on other shards must remain available.
	openGates [4096]sync.Mutex
}

// BeginForegroundWrite marks the interval in which a local export is
// receiving or persisting one foreground write. It is intentionally an
// optional, atomic scheduler hint: namespace publication, hashing, Sync,
// fsync, acknowledgements and crash recovery remain owned by DataFile.WriteAt
// and the normal writeback path. The returned release is safe to call more
// than once so HTTP cancellation/defer paths cannot underflow the counter.
func (f *FileSystem) BeginForegroundWrite() func() {
	if f == nil || f.staging == nil {
		return func() {}
	}
	f.rawLastActivity.Store(time.Now().UnixNano())
	f.foregroundWrites.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			f.rawLastActivity.Store(time.Now().UnixNano())
			f.foregroundWrites.Add(-1)
		})
	}
}

// Format returns the versioned structural format confirmed when the engine was
// opened. Compression is selected by each chunk reference's codec.
func (f *FileSystem) Format() fsformat.Volume { return f.format }

// PreparedExternalDirectSupported reports that opened data files expose the
// optional ordered-range mapping primitive. History keeps its independent
// durable Update/Sync steps and therefore keeps this capability disabled.
func (f *FileSystem) PreparedExternalDirectSupported() bool {
	return f != nil && f.history == nil && f.reclaim == nil
}

// reconcileQuota requires the quota barrier exclusively so a snapshot captured
// for loss recovery cannot overwrite a successful create that commits while the
// snapshot is being built. Create admission takes the read side from reservation
// through publication; ordinary writes grow usage without that lock, so the
// snapshot is published only if the accounting epoch did not move while it was
// being built. A stale attempt is discarded and retried; if writers keep moving
// the epoch, the current (possibly over-counted) usage is kept instead of
// publishing a snapshot that could lose an accepted grow.
func (f *FileSystem) reconcileQuota() {
	f.quotaSync.Lock()
	defer f.quotaSync.Unlock()
	for attempt := 0; attempt < 3; attempt++ {
		epoch := f.quota.Epoch()
		snapshot := f.namespace.Snapshot()
		if f.quota.ReconcileIfUnchanged(snapshot, epoch) {
			return
		}
	}
}

// New applies shared options, validates the resulting config and starts the
// storage engine. Configure it once, then select a FUSE, Afero or blk export.
func New(config Config, options ...option.Option) (filesystem *FileSystem, err error) {
	for _, configure := range options {
		if configure == nil {
			return nil, errors.New("nil storage option")
		}
		configure(&config)
	}
	if config.Remote != nil {
		return nil, errors.New("remote storage must be opened with clusterfs.Open")
	}
	if config.Chunks == nil || (config.Namespace == nil && config.Metadata == nil) {
		return nil, errors.New("namespace or metadata options, and chunk store are required")
	}
	if config.Namespace != nil && config.Metadata != nil {
		return nil, errors.New("choose injected namespace or metadata options, not both")
	}
	if config.DirectoryPageSize == 0 {
		config.DirectoryPageSize = meta.DefaultDirectoryPageSize
	}
	if config.DirectoryPageSize < 1 || config.DirectoryPageSize > meta.MaxDirectoryPageSize {
		return nil, fmt.Errorf("directory page size must be in 1..%d", meta.MaxDirectoryPageSize)
	}
	if config.ChunkSize == 0 {
		config.ChunkSize = chunk.DefaultSize
	}
	if config.ChunkSize <= 0 {
		return nil, errors.New("chunk size must be greater than zero")
	}
	chunking, err := config.Chunking.Normalize(config.ChunkSize)
	if err != nil {
		return nil, err
	}
	if err := validatePrivateLocal(config, chunking.Mode == chunk.Fixed); err != nil {
		return nil, err
	}
	read := ReadConfig{CacheBytes: 128 << 20, Workers: 4, Ahead: 4, RawRefill: true}
	if config.Read != nil {
		read = *config.Read
	}
	if read.CacheBytes < 0 || read.Ahead < 0 || read.Workers < 0 {
		return nil, errors.New("read cache bytes, workers and ahead must not be negative")
	}
	if read.Workers == 0 {
		read.Workers = 4
	}
	if read.CacheBytes > 0 && read.CacheBytes < int64(config.ChunkSize) {
		return nil, errors.New("decoded read cache must fit at least one chunk, or be disabled")
	}
	// Leave half the cache for foreground chunks and requests still arriving
	// within them. A full-cache read-ahead window can repeatedly evict and
	// reload the current chunk under deep, out-of-order FUSE reads.
	if slots := read.CacheBytes / int64(config.ChunkSize); slots > 0 {
		maxAhead := slots / 2
		if slots == 1 {
			maxAhead = 0
		}
		if int64(read.Ahead) > maxAhead {
			read.Ahead = int(maxAhead)
		}
	}
	config.StatFSMode = strings.ToLower(strings.TrimSpace(config.StatFSMode))
	if config.StatFSMode == "" {
		config.StatFSMode = "logical"
	}
	if config.StatFSMode != "logical" && config.StatFSMode != "physical" {
		return nil, errors.New("statfs mode must be logical or physical")
	}
	if config.QuotaBytes < 0 {
		return nil, errors.New("quota bytes must not be negative")
	}
	var history *historyState
	if config.History != nil {
		if config.History.JournalCodec != "" && config.History.JournalCodec != "raw" && config.History.JournalCodec != "minlz" {
			return nil, errors.New("history journal codec must be minlz or raw")
		}
		if config.History.Mode != "" && config.History.Mode != "backend" && config.History.Mode != "journal" {
			return nil, errors.New("history mode must be backend or journal")
		}
		if config.History.Mode == "journal" && config.Staging == nil {
			return nil, errors.New("history journal requires a persistent raw writeback cache")
		}
		if config.History.JournalBytes < 0 || config.History.JournalBytes > 1<<30 {
			return nil, errors.New("history journal bytes must be in 0..1GiB")
		}
		if config.History.Mode == "journal" && config.History.JournalBytes > 0 && config.History.JournalBytes < 1024 {
			return nil, errors.New("history journal must fit at least 1KiB")
		}
		retention, err := config.History.Normalize()
		if err != nil {
			return nil, err
		}
		history = &historyState{retention: retention}
	}
	wantedFormat, err := fsformat.New(int64(config.ChunkSize))
	if err != nil {
		return nil, err
	}
	wantedFormat.Chunking, wantedFormat.ChunkMin, wantedFormat.ChunkAvg, wantedFormat.ChunkMax = chunking.Mode, uint64(chunking.MinSize), uint64(chunking.AvgSize), uint64(chunking.MaxSize)
	var ownedMetadata meta.Engine
	if config.Metadata != nil {
		ownedMetadata, err = meta.Open(*config.Metadata)
		if err != nil {
			return nil, err
		}
		defer func() {
			if err != nil {
				err = errors.Join(err, ownedMetadata.Close())
			}
		}()
		config.Namespace, err = meta.OpenNamespace(context.Background(), ownedMetadata)
		if err != nil {
			return nil, err
		}
	}
	volumeFormat, err := meta.EnsureFormat(context.Background(), config.Namespace.Store().Engine, wantedFormat)
	if err != nil {
		return nil, err
	}
	backendIdentity := ""
	if provider, ok := config.Chunks.Backend.(interface{ StorageIdentity() string }); ok {
		backendIdentity = provider.StorageIdentity()
	}
	if err := meta.EnsureBackendIdentity(context.Background(), config.Namespace.Store().Engine, backendIdentity); err != nil {
		return nil, err
	}
	if config.Workers <= 0 {
		config.Workers = runtime.GOMAXPROCS(0)
		if config.Workers < 2 {
			config.Workers = 2
		}
		if config.Workers > 8 {
			config.Workers = 8
		}
	}
	if config.WriteQueue <= 0 {
		config.WriteQueue = config.Workers * 8
	}
	pool, err := utils.NewPool(context.Background(), config.Workers, config.WriteQueue)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = pool.Close()
		}
	}()
	if config.Chunks.Cache == nil {
		config.Chunks.Cache = config.Cache
	}
	config.Chunks.Admission = config.ChunkAdmission
	config.Chunks.Chunking = chunking
	if config.Chunks.Decoders == nil {
		if provider, ok := config.Chunks.Codec.(interface{ Decoders() map[string]codec.Codec }); ok {
			config.Chunks.Decoders = provider.Decoders()
		}
	}
	if config.Chunks.Fallback == nil {
		if _, ok := config.Chunks.Codec.(*codec.FPGA); ok {
			// Keep the hardware and pure-CPU comparisons on the same gzip wire
			// format. A failed XDMA transaction therefore falls back to the
			// normal Go gzip encoder rather than silently switching algorithms.
			fallback, err := codec.NewGzip(1)
			if err != nil {
				return nil, err
			}
			config.Chunks.Fallback = fallback
		}
	}
	if config.ChunkAttempts <= 0 {
		config.ChunkAttempts = 3
	}
	if config.ChunkRetryBackoff <= 0 {
		config.ChunkRetryBackoff = 50 * time.Millisecond
	}
	if config.Chunks.MaxAttempts <= 0 {
		config.Chunks.MaxAttempts = config.ChunkAttempts
	}
	if config.Chunks.RetryBackoff <= 0 {
		config.Chunks.RetryBackoff = config.ChunkRetryBackoff
	}
	quotaState := quota.NewState(config.QuotaBytes, config.Namespace.Snapshot())
	f := &FileSystem{
		directoryPageSize: config.DirectoryPageSize,
		statFSMode:        config.StatFSMode,
		namespace:         config.Namespace,
		chunks:            config.Chunks,
		cache:             config.Cache,
		splitter:          chunk.Splitter{Size: config.ChunkSize},
		format:            volumeFormat,

		pool:              pool,
		quota:             quotaState,
		diag:              newDiagnostics(),
		startedAt:         time.Now().UTC(),
		staging:           config.Staging,
		syncBackend:       config.SyncBackend,
		stagedFiles:       make(map[uint64]*stagedFile),
		stagedBufferLimit: int64(config.WriteQueue),
		history:           history,
	}
	if history != nil {
		if err := config.Namespace.Store().WalkHistory(context.Background(), func(v meta.HistoryVersion) error {
			return f.validateHistoryVersion(v)
		}); err != nil {
			return nil, fmt.Errorf("open history: %w", err)
		}
	}
	pins := make(map[string]int)
	snapshot := config.Namespace.Snapshot()
	checkedCodecs := make(map[string]struct{})
	for _, entry := range snapshot.Entries {
		for _, ref := range entry.Chunks {
			if ref.Hash == "" {
				continue
			}
			if ref.Codec != chunk.StagedCodec {
				leaves, err := chunk.LeafRefs(ref)
				if err != nil {
					_ = pool.Close()
					return nil, fmt.Errorf("chunk %s: %w", ref.Hash, err)
				}
				for _, leaf := range leaves {
					if err := config.Chunks.CheckCodec(leaf.Codec); err != nil {
						_ = pool.Close()
						return nil, err
					}
				}
				if _, checked := checkedCodecs[ref.Codec]; checked {
					continue
				}
				if err := config.Chunks.CheckCodec(ref.Codec); err != nil {
					_ = pool.Close()
					return nil, fmt.Errorf("chunk %s: %w", ref.Hash, err)
				}
				checkedCodecs[ref.Codec] = struct{}{}
				continue
			}
			if config.Staging == nil {
				_ = pool.Close()
				return nil, errors.New("pending raw chunks require their original writeback cache; enable writeback and restore the matching --cache path")
			}
			if ref.RawSize <= 0 || ref.RawSize > int64(config.ChunkSize) {
				_ = pool.Close()
				return nil, errors.New("invalid pending raw chunk size")
			}
			pins[ref.Hash]++
		}
	}
	if config.Staging != nil {
		config.Chunks.SkipWriteCache = true
		if err := config.Staging.Recover(pins); err != nil {
			_ = pool.Close()
			return nil, err
		}
		f.rawBuffers = newRawBufferPool(config.ChunkSize)
		f.stagedQueue = newStagedQueue(f, config.Workers)
		for _, entry := range snapshot.Entries {
			for index, ref := range entry.Chunks {
				if ref.Codec == chunk.StagedCodec {
					f.stagedQueue.submit(entry.Inode, index, ref)
				}
			}
		}
	}
	if read.RawRefill && f.staging != nil {
		f.rawRefill = newRawRefiller(f.staging, int64(config.ChunkSize)*8)
	}
	if read.CacheBytes > 0 {
		f.decoded, err = reader.New(reader.Config{CacheBytes: read.CacheBytes, Workers: read.Workers, Ahead: read.Ahead}, f.loadBackendChunk)
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		f.readAhead = read.Ahead
		f.borrowedReads.resize(read.CacheBytes)
	}
	if err := f.startHistoryJournal(config.History); err != nil {
		_ = f.Close()
		return nil, err
	}
	// 在删除无名 inode 之前检查保留根。此时回收器尚未启动，失败路径不能触发物理删除。
	var reclaim *localReclaimer
	if config.PrivateLocalReclaim {
		reclaim, err = newLocalReclaimer(f)
		if err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	// A previous process's unlinked inodes have no surviving owners. Recover
	// the history journal first so its committed versions retain their objects.
	if orphans := f.namespace.OrphanInodes(); len(orphans) != 0 {
		if err := f.reapOrphans(context.Background()); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := f.SyncMetadata(context.Background()); err != nil {
			_ = f.Close()
			return nil, err
		}
		// 复用启动时校验过的快照，只交回已持久退休的引用。其余 inode
		// 可能仍在使用相同的内容地址，后台照常复查活引用并保护并发复用。
		if reclaim != nil {
			for _, inode := range orphans {
				reclaim.retire(snapshot.Entries[inode].Chunks)
			}
		}
	}
	if config.MetadataBackup != nil {
		if err := f.startMetadataBackup(*config.MetadataBackup); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	// 所有启动检查完成后再交给后台协程，由 Close 负责排空。
	if reclaim != nil {
		f.reclaim = reclaim
		reclaim.start()
	}
	f.ownedMetadata = ownedMetadata
	return f, nil
}

// Close persists local writes and stops workers. With raw writeback, call Sync
// first to also drain backend uploads. Release FUSE handles before closing.
func (f *FileSystem) Close() error {
	if f == nil {
		return nil
	}
	f.closeOnce.Do(func() {
		// 写入池和最后的孤儿清理都可能产生旧引用，先等它们结束，再由回收器处理余下提示。
		f.closeErr = f.close()
		if f.closeErr != nil && f.reclaim != nil {
			f.reclaim.cancel()
		}
		if reclaimErr := f.reclaim.close(); reclaimErr != nil {
			f.closeErr = errors.Join(f.closeErr, reclaimErr)
		}
		if f.history != nil && f.history.journal != nil {
			f.closeErr = errors.Join(f.closeErr, f.history.journal.log.Close())
		}
		if f.ownedMetadata != nil {
			f.closeErr = errors.Join(f.closeErr, f.ownedMetadata.Close())
		}
	})
	return f.closeErr
}

func (f *FileSystem) close() error {
	f.stopOrphanReaper()
	var backupErr error
	if f.backup != nil {
		f.backup.Stop()
	}
	historyErr := f.stopHistoryJournal()
	if f.rawRefill != nil {
		f.rawRefill.close()
	}
	if f.decoded != nil {
		f.borrowedReads.close()
		f.decoded.Close()
	}
	if f.staging != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := f.flushAllStaged(ctx)
		if err == nil {
			err = f.waitAllRawStaged(ctx)
		}
		if err == nil {
			err = f.syncStagedMetadata(ctx)
		}
		cancel()
		if f.backup != nil && err == nil {
			backupErr = f.backup.Close()
		}
		f.stagedQueue.stop()
		// An in-flight upload may replace a ref after the first local sync.
		// Drain those final retirements before releasing the cache process lock.
		if err == nil {
			finalCtx, finalCancel := context.WithTimeout(context.Background(), 30*time.Second)
			err = f.syncStagedMetadata(finalCtx)
			finalCancel()
		}
		if f.pool != nil {
			if err != nil {
				_ = f.pool.Close()
			} else {
				_ = f.pool.Wait()
			}
		}
		f.releaseStagedMemory()
		f.rawBuffers.close()
		return errors.Join(err, backupErr, historyErr)
	}
	if f.pool == nil {
		if f.backup != nil {
			return errors.Join(f.backup.Close(), historyErr)
		}
		return historyErr
	}
	poolErr := errors.Join(f.pool.Wait(), f.sharedHandleErrors())
	if f.backup != nil && poolErr == nil {
		backupErr = f.backup.Close()
	}
	return errors.Join(poolErr, backupErr, historyErr)
}

func (f *FileSystem) readAt(ctx context.Context, inode uint64, dest []byte, off int64) ([]byte, error) {
	// 旧引用可能在解锁后继续读取，回收器必须等待本次操作退出。
	if g := f.reclaim; g != nil {
		defer g.leave(g.enter())
	}
	entry, err := f.namespace.Get(inode)
	if err != nil {
		return nil, err
	}
	if off >= entry.Size || len(dest) == 0 {
		return dest[:0], nil
	}
	limit := int64(len(dest))
	if remaining := entry.Size - off; remaining < limit {
		limit = remaining
	}
	result := dest[:int(limit)]
	for len(result) > 0 {
		chunkIndex := off / int64(f.splitter.Size)
		chunkOffset := int(off % int64(f.splitter.Size))
		want := f.splitter.Size - chunkOffset
		if want > len(result) {
			want = len(result)
		}
		raw, err := f.readChunk(ctx, entry, int(chunkIndex))
		if err != nil {
			return nil, err
		}
		copy(result[:want], raw[chunkOffset:chunkOffset+want])
		result = result[want:]
		off += int64(want)
	}
	return dest[:int(limit)], nil
}

func (f *FileSystem) writeAt(ctx context.Context, inode uint64, data []byte, off int64) error {
	// 旧引用可能在解锁后继续读取，回收器必须等待本次操作退出。
	if g := f.reclaim; g != nil {
		defer g.leave(g.enter())
	}
	if err := f.checkWriteRange(off, len(data)); err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	entry, err := f.namespace.Get(inode)
	if err != nil {
		return err
	}
	if entry.Kind != meta.KindFile {
		return syscall.EISDIR
	}
	end := off + int64(len(data))
	newSize := entry.Size
	if end > newSize {
		newSize = end
	}
	if err := f.quota.Grow(inode, newSize); err != nil {
		return err
	}
	first := int(off / int64(f.splitter.Size))
	last := int((end - 1) / int64(f.splitter.Size))
	refs := append([]chunk.Ref(nil), entry.Chunks...)
	for len(refs) <= last {
		refs = append(refs, chunk.Ref{})
	}
	for index := first; index <= last; index++ {
		raw, mapped, err := f.readChunkForWrite(ctx, entry, index)
		if err != nil {
			f.reconcileQuota()
			return err
		}
		start := int64(index * f.splitter.Size)
		chunkSize := int64(f.splitter.Size)
		chunkEnd := start + chunkSize
		if newSize < chunkEnd {
			chunkEnd = newSize
		}
		copyStart := off
		if copyStart < start {
			copyStart = start
		}
		copyEnd := end
		if copyEnd > chunkEnd {
			copyEnd = chunkEnd
		}
		if copyEnd > copyStart {
			rawFrom := copyStart - start
			dataFrom := copyStart - off
			copy(raw[rawFrom:rawFrom+(copyEnd-copyStart)], data[dataFrom:dataFrom+(copyEnd-copyStart)])
		}
		ref, err := f.putLocalChunk(ctx, raw[:chunkEnd-start])
		releaseRawChunk(raw, mapped)
		if err != nil {
			f.reconcileQuota()
			return err
		}
		refs[index] = ref
	}
	entry.Size = newSize
	entry.Chunks = refs[:int((newSize+int64(f.splitter.Size)-1)/int64(f.splitter.Size))]
	entry.ModTime = time.Now().UTC()
	entry.ChangeTime = entry.ModTime
	if err := f.namespace.Update(ctx, entry); err != nil {
		f.reconcileQuota()
		return err
	}
	return nil
}

func (f *FileSystem) resize(ctx context.Context, entry *meta.Entry, size int64) error {
	if size < 0 {
		return errors.New("negative file size")
	}
	if size == entry.Size {
		entry.ModTime = time.Now().UTC()
		entry.ChangeTime = entry.ModTime
		return nil
	}
	if err := f.quota.Set(entry.Inode, size); err != nil {
		return err
	}
	if size < entry.Size {
		count := int((size + int64(f.splitter.Size) - 1) / int64(f.splitter.Size))
		if count == 0 {
			entry.Chunks = nil
		} else {
			lastSize := size - int64((count-1)*f.splitter.Size)
			refs := append([]chunk.Ref(nil), entry.Chunks[:min(count, len(entry.Chunks))]...)
			// A logical extension need not extend the last stored object or
			// create refs for holes. Keep a short immutable object unchanged
			// when the new end is still in its implicit zero suffix.
			if count <= len(refs) && refs[count-1].Hash != "" && refs[count-1].RawSize > lastSize {
				raw, err := f.readChunk(ctx, *entry, count-1)
				if err != nil {
					f.reconcileQuota()
					return err
				}
				ref, err := f.putLocalChunk(ctx, raw[:lastSize])
				if err != nil {
					f.reconcileQuota()
					return err
				}
				refs[count-1] = ref
			}
			entry.Chunks = refs
		}
	}
	entry.Size = size
	entry.ModTime = time.Now().UTC()
	entry.ChangeTime = entry.ModTime
	return nil
}

func (f *FileSystem) readChunkForWrite(ctx context.Context, entry meta.Entry, index int) ([]byte, bool, error) {
	if index < 0 || index >= len(entry.Chunks) || entry.Chunks[index].Hash == "" {
		raw, mapped, err := allocateRawChunk(f.splitter.Size)
		if err != nil {
			return nil, false, err
		}
		return raw, mapped, nil
	}
	raw, err := f.readChunk(ctx, entry, index)
	if err != nil {
		return nil, false, err
	}
	// Cached decoded chunks are immutable and may be read by other handles.
	mutable := make([]byte, f.splitter.Size)
	copy(mutable, raw)
	return mutable, false, nil
}

func (f *FileSystem) readChunk(ctx context.Context, entry meta.Entry, index int) ([]byte, error) {
	if index < 0 || index >= len(entry.Chunks) || entry.Chunks[index].Hash == "" {
		return make([]byte, f.splitter.Size), nil
	}
	ref := entry.Chunks[index]
	return f.readRef(ctx, entry.Inode, index, ref)
}

func (f *FileSystem) readRef(ctx context.Context, inode uint64, index int, ref chunk.Ref) ([]byte, error) {
	if f.staging != nil {
		raw, found, err := f.readStagedChunk(ref)
		if err != nil {
			return nil, err
		}
		if found {
			return raw, nil
		}
		if ref.Codec == chunk.StagedCodec {
			_, latest, err := f.namespace.GetChunk(inode, index)
			if err != nil {
				return nil, err
			}
			if latest.Codec == chunk.StagedCodec || latest.Hash != ref.Hash {
				return nil, errors.New("dirty raw chunk missing from writeback cache")
			}
			ref = latest
		}
	}
	return f.readBackendChunk(ctx, ref)
}

func (f *FileSystem) loadBackendChunk(ctx context.Context, ref chunk.Ref) ([]byte, error) {
	raw := *bytes.NewBuffer(make([]byte, 0, ref.RawSize))
	if err := f.chunks.Get(ctx, ref, &raw); err != nil {
		return nil, err
	}
	data := raw.Bytes()
	if int64(len(data)) != ref.RawSize {
		return nil, fmt.Errorf("chunk %s raw size mismatch: got=%d want=%d", ref.Hash, len(data), ref.RawSize)
	}
	if len(data) > f.splitter.Size {
		return nil, errors.New("chunk exceeds configured chunk size")
	}
	if f.rawRefill != nil {
		f.rawRefill.offer(ref, data)
	}
	return data, nil
}

// DirectoryPageSize is the bounded page shared by FUSE and Afero enumeration.
func (f *FileSystem) DirectoryPageSize() int { return f.directoryPageSize }
