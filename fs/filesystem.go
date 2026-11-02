// Package fs implements the FUSE view of compactfs.
package fs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/cache"
	"github.com/lfhy/compactfs/cache/readcache"
	"github.com/lfhy/compactfs/cache/writeback"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/metadata"
	"github.com/lfhy/compactfs/utils"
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

type Config struct {
	Namespace *metadata.Namespace
	Chunks    *chunk.Store
	Cache     *cache.Cache
	Staging   *writeback.Store
	// SyncBackend makes file fsync wait for encoding and backend persistence.
	// With Staging and the default false, fsync guarantees local durability.
	SyncBackend       bool
	ChunkSize         int
	AttrTTL           time.Duration
	Mount             fuse.MountOptions
	Workers           int
	WriteQueue        int
	ChunkAttempts     int
	ChunkRetryBackoff time.Duration
	// Read controls decoded backend caching and sequential read ahead. Nil
	// selects bounded defaults, independently of the optional SSD cache.
	Read *ReadConfig
	// QuotaBytes limits the sum of logical file sizes exposed by FUSE. Zero is
	// unlimited; compressed backend bytes are reported separately by quota.
	QuotaBytes int64
}

// FileSystem is a persistent chunk-backed namespace exposed through FUSE.
type FileSystem struct {
	namespace         *metadata.Namespace
	chunks            *chunk.Store
	cache             *cache.Cache
	splitter          chunk.Splitter
	attrTTL           time.Duration
	mount             fuse.MountOptions
	pool              *utils.Pool
	quota             *quotaState
	diag              *diagnostics
	mountPoint        string
	startedAt         time.Time
	control           *controlServer
	controlMu         sync.Mutex
	staging           *writeback.Store
	syncBackend       bool
	stagedQueue       *stagedQueue
	stagedMu          sync.Mutex
	stagedFiles       map[uint64]*stagedFile
	retireMu          sync.Mutex
	retired           []string
	stagedBufferLimit int64
	stagedBuffers     atomic.Int64
	stagedMutable     atomic.Int64
	rawPendingJobs    atomic.Int64
	rawPendingBytes   atomic.Int64
	rawErrors         atomic.Int64
	rawBuffers        *rawBufferPool
	rawRefill         *rawRefiller
	decoded           *readcache.Cache
	readAhead         int
}

func New(config Config) (*FileSystem, error) {
	if config.Namespace == nil || config.Chunks == nil {
		return nil, errors.New("namespace and chunk store are required")
	}
	if config.ChunkSize == 0 {
		config.ChunkSize = chunk.DefaultSize
	}
	if config.ChunkSize <= 0 {
		return nil, errors.New("chunk size must be greater than zero")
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
	if config.QuotaBytes < 0 {
		return nil, errors.New("quota bytes must not be negative")
	}
	if config.AttrTTL <= 0 {
		config.AttrTTL = time.Second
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
	if config.Chunks.Cache == nil {
		config.Chunks.Cache = config.Cache
	}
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
	quota := newQuotaState(config.QuotaBytes, config.Namespace.Snapshot())
	f := &FileSystem{
		namespace:         config.Namespace,
		chunks:            config.Chunks,
		cache:             config.Cache,
		splitter:          chunk.Splitter{Size: config.ChunkSize},
		attrTTL:           config.AttrTTL,
		mount:             config.Mount,
		pool:              pool,
		quota:             quota,
		diag:              newDiagnostics(),
		staging:           config.Staging,
		syncBackend:       config.SyncBackend,
		stagedFiles:       make(map[uint64]*stagedFile),
		stagedBufferLimit: int64(config.WriteQueue),
	}
	pins := make(map[string]int)
	snapshot := config.Namespace.Snapshot()
	for _, entry := range snapshot.Entries {
		for _, ref := range entry.Chunks {
			if ref.Codec != chunk.StagedCodec {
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
		f.decoded, err = readcache.New(readcache.Config{CacheBytes: read.CacheBytes, Workers: read.Workers, Ahead: read.Ahead}, f.loadBackendChunk)
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		f.readAhead = read.Ahead
	}
	return f, nil
}

// Close persists local writes and stops workers. With raw writeback, call Sync
// first to also drain backend uploads. Release FUSE handles before closing.
func (f *FileSystem) Close() error {
	if f == nil {
		return nil
	}
	f.stopControl()
	if f.rawRefill != nil {
		f.rawRefill.close()
	}
	if f.decoded != nil {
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
		return err
	}
	if f.pool == nil {
		return nil
	}
	return f.pool.Wait()
}

func (f *FileSystem) Root() *Node {
	entry, err := f.namespace.Get(1)
	if err != nil {
		return &Node{FS: f, Entry: metadata.Entry{Inode: 1, Kind: metadata.KindDirectory, Mode: 0o755}}
	}
	return &Node{FS: f, Entry: entry}
}

func (f *FileSystem) Mount(mountpoint string) (*fuse.Server, error) {
	if mountpoint == "" {
		return nil, errors.New("mountpoint is empty")
	}
	mountOptions := f.mount
	// Reads snapshot immutable refs and perform I/O outside the inode lock in
	// both modes. Async DIO must not depend on having a raw SSD write cache.
	// Parallel direct writes remain conditional in Open/Create.
	mountOptions.ExtraCapabilities |= fuse.CAP_ASYNC_DIO
	if mountOptions.MaxBackground == 0 {
		mountOptions.MaxBackground = 128
	}
	// go-fuse 默认只协商 128 KiB；大顺序写会因此产生八倍 FUSE 请求。
	// 1 MiB 与 Linux FUSE v4.20+ 的常用上限一致，旧内核会在库内自动限幅。
	if mountOptions.MaxWrite == 0 {
		mountOptions.MaxWrite = 1 << 20
	}
	if mountOptions.MaxReadAhead == 0 {
		mountOptions.MaxReadAhead = mountOptions.MaxWrite
	}
	options := &fusefs.Options{MountOptions: mountOptions, RootStableAttr: &fusefs.StableAttr{Ino: 1, Mode: syscall.S_IFDIR}}
	server, err := fusefs.Mount(mountpoint, f.Root(), options)
	if err != nil {
		return nil, err
	}
	if absolute, absErr := filepath.Abs(mountpoint); absErr == nil {
		f.mountPoint = filepath.Clean(absolute)
	} else {
		f.mountPoint = mountpoint
	}
	f.startedAt = time.Now().UTC()
	if err := f.startControl(mountpoint); err != nil {
		_ = server.Unmount()
		return nil, err
	}
	return server, nil
}

// Node is one directory or regular file inode. Metadata remains authoritative;
// the embedded go-fuse inode only holds kernel-side references and children.
type Node struct {
	fusefs.Inode
	FS    *FileSystem
	Entry metadata.Entry
}

func (n *Node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if n.Entry.Kind != metadata.KindDirectory {
		return nil, syscall.ENOTDIR
	}
	entry, err := n.FS.namespace.Lookup(n.Entry.Inode, name)
	if err != nil {
		return nil, errno(err)
	}
	child := n.newChild(ctx, entry)
	if !n.AddChild(name, child, false) {
		child = n.GetChild(name)
	}
	fillEntry(out, entry, n.FS.attrTTL)
	return child, 0
}

func (n *Node) Getattr(_ context.Context, _ fusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	entry, _, err := n.FS.namespace.GetChunk(n.Entry.Inode, -1)
	if err != nil {
		return errno(err)
	}
	if n.FS.staging != nil && entry.Kind == metadata.KindFile {
		state := n.FS.stagedFile(entry.Inode)
		state.mu.Lock()
		if state.loaded {
			entry.Size = state.size
			entry.ModTime = state.modTime
		}
		state.mu.Unlock()
	}
	fillAttr(&out.Attr, entry)
	out.SetTimeout(n.FS.attrTTL)
	return 0
}

func (n *Node) Opendir(_ context.Context) syscall.Errno {
	if n.Entry.Kind != metadata.KindDirectory {
		return syscall.ENOTDIR
	}
	return 0
}

func (n *Node) Readdir(_ context.Context) (fusefs.DirStream, syscall.Errno) {
	entries, err := n.FS.namespace.List(n.Entry.Inode)
	if err != nil {
		return nil, errno(err)
	}
	items := make([]fuse.DirEntry, 0, len(entries))
	for _, entry := range entries {
		items = append(items, fuse.DirEntry{Ino: entry.Inode, Name: entry.Name, Mode: typeMode(entry)})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
	return fusefs.NewListDirStream(items), 0
}

func (n *Node) Open(_ context.Context, _ uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	if n.Entry.Kind != metadata.KindFile {
		return nil, 0, syscall.EISDIR
	}
	// Direct I/O lets the kernel issue large concurrent FUSE requests without
	// first copying the stream through its page cache. Decoded backend chunks
	// are shared by the filesystem, while mutable writes have explicit
	// write-back ownership in Handle.
	flags := uint32(fuse.FOPEN_DIRECT_IO)
	if n.FS.staging != nil {
		flags |= fuse.FOPEN_PARALLEL_DIRECT_WRITES
	}
	return &Handle{node: n}, flags, 0
}

func (n *Node) Create(ctx context.Context, name string, _ uint32, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, fusefs.FileHandle, uint32, syscall.Errno) {
	entry, err := n.FS.namespace.Create(ctx, n.Entry.Inode, name, metadata.KindFile, mode&0o7777, 0, 0)
	if err != nil {
		return nil, nil, 0, errno(err)
	}
	child := n.newChild(ctx, entry)
	n.AddChild(name, child, false)
	fillEntry(out, entry, n.FS.attrTTL)
	flags := uint32(0)
	if n.FS.staging != nil {
		flags = fuse.FOPEN_DIRECT_IO | fuse.FOPEN_PARALLEL_DIRECT_WRITES
	}
	return child, &Handle{node: child.EmbeddedInode().Operations().(*Node)}, flags, 0
}

func (n *Node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	entry, err := n.FS.namespace.Create(ctx, n.Entry.Inode, name, metadata.KindDirectory, mode&0o7777, 0, 0)
	if err != nil {
		return nil, errno(err)
	}
	child := n.newChild(ctx, entry)
	n.AddChild(name, child, false)
	fillEntry(out, entry, n.FS.attrTTL)
	return child, 0
}

func (n *Node) Unlink(ctx context.Context, name string) syscall.Errno {
	entry, err := n.FS.namespace.Lookup(n.Entry.Inode, name)
	if err != nil {
		return errno(err)
	}
	if entry.Kind != metadata.KindFile {
		return syscall.EISDIR
	}
	if n.FS.staging != nil {
		state := n.FS.stagedFile(entry.Inode)
		state.mu.Lock()
		defer state.mu.Unlock()
		latest, err := n.FS.namespace.Get(entry.Inode)
		if err != nil {
			return errno(err)
		}
		if err := n.FS.namespace.Remove(ctx, entry.Inode); err != nil {
			return errno(err)
		}
		for index, pending := range state.pending {
			n.FS.rawBuffers.put(pending.raw, pending.mapped)
			delete(state.pending, index)
			n.FS.stagedBuffers.Add(-1)
			n.FS.stagedMutable.Add(-1)
		}
		state.active = make(map[int]*pendingChunk)
		state.loaded = false
		for _, ref := range latest.Chunks {
			n.FS.retireStaged(ref)
		}
		if err := n.FS.syncStagedMetadata(ctx); err != nil {
			return errno(err)
		}
		n.FS.quota.remove(entry.Inode)
		n.RmChild(name)
		return 0
	}
	if err := n.FS.namespace.Remove(ctx, entry.Inode); err != nil {
		return errno(err)
	}
	n.FS.quota.remove(entry.Inode)
	n.RmChild(name)
	return 0
}

func (n *Node) Rmdir(ctx context.Context, name string) syscall.Errno {
	entry, err := n.FS.namespace.Lookup(n.Entry.Inode, name)
	if err != nil {
		return errno(err)
	}
	if entry.Kind != metadata.KindDirectory {
		return syscall.ENOTDIR
	}
	if err := n.FS.namespace.Remove(ctx, entry.Inode); err != nil {
		return errno(err)
	}
	n.RmChild(name)
	return 0
}

func (n *Node) Rename(ctx context.Context, name string, newParent fusefs.InodeEmbedder, newName string, _ uint32) syscall.Errno {
	entry, err := n.FS.namespace.Lookup(n.Entry.Inode, name)
	if err != nil {
		return errno(err)
	}
	parent, ok := newParent.(*Node)
	if !ok || parent.FS != n.FS {
		return syscall.EXDEV
	}
	if err := n.FS.namespace.Rename(ctx, entry.Inode, parent.Entry.Inode, newName); err != nil {
		return errno(err)
	}
	n.RmChild(name)
	child := parent.newChild(ctx, mustEntry(n.FS.namespace.Get(entry.Inode)))
	parent.AddChild(newName, child, true)
	return 0
}

func (n *Node) Setattr(ctx context.Context, _ fusefs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if n.FS.staging != nil {
		return n.setattrStaged(ctx, in, out)
	}
	entry, err := n.FS.namespace.Get(n.Entry.Inode)
	if err != nil {
		return errno(err)
	}
	if size, ok := in.GetSize(); ok {
		if entry.Kind != metadata.KindFile {
			return syscall.EISDIR
		}
		if err := n.FS.resize(ctx, &entry, int64(size)); err != nil {
			return errno(err)
		}
	}
	if mode, ok := in.GetMode(); ok {
		entry.Mode = mode
	}
	if uid, ok := in.GetUID(); ok {
		entry.UID = uid
	}
	if gid, ok := in.GetGID(); ok {
		entry.GID = gid
	}
	if modTime, ok := in.GetMTime(); ok {
		entry.ModTime = modTime
	}
	if err := n.FS.namespace.Update(ctx, entry); err != nil {
		n.FS.quota.reconcile(n.FS.namespace.Snapshot())
		return errno(err)
	}
	fillAttr(&out.Attr, entry)
	return 0
}

func (n *Node) newChild(ctx context.Context, entry metadata.Entry) *fusefs.Inode {
	child := &Node{FS: n.FS, Entry: entry}
	return n.NewPersistentInode(ctx, child, fusefs.StableAttr{Ino: entry.Inode, Mode: typeMode(entry)})
}

type Handle struct {
	node   *Node
	mu     sync.Mutex
	metaMu sync.Mutex
	// Concurrent FUSE writes may enter the same handle. A read lock keeps
	// them from waiting behind one another just to establish the write/flush
	// ordering; Flush takes the exclusive side and waits for all active writes.
	flushMu     sync.RWMutex
	readMu      sync.Mutex
	readSeen    bool
	readEnd     int64
	entry       metadata.Entry
	entryLoaded bool
	pending     map[int]*pendingChunk
	active      map[int]*pendingChunk
	jobs        map[*pendingChunk]struct{}
	firstErr    error
}

func (h *Handle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	d := h.node.FS.diag
	started := time.Now()
	if d != nil {
		d.fuseOperations.Add(1)
		d.readOperations.Add(1)
		defer func() { d.readNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	if off < 0 {
		h.node.FS.recordHandleError("read", h, syscall.EINVAL)
		return fuse.ReadResultData(nil), syscall.EINVAL
	}
	if h.node.FS.staging != nil {
		result, err := h.readStaged(ctx, dest, off)
		if err != nil {
			h.node.FS.recordHandleError("read", h, err)
			return fuse.ReadResultData(nil), errno(err)
		}
		result, status := prepareReadResult(result, dest)
		if status != 0 {
			h.node.FS.recordHandleError("read", h, status)
			return result, status
		}
		if d != nil {
			d.readBytes.Add(int64(result.Size()))
		}
		return result, 0
	}
	result, err := h.readUnstagedResult(ctx, dest, off)
	if err != nil {
		h.node.FS.recordHandleError("read", h, err)
		return fuse.ReadResultData(nil), errno(err)
	}
	if d != nil {
		d.readBytes.Add(int64(result.Size()))
	}
	return prepareReadResult(result, dest)
}

func (h *Handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	d := h.node.FS.diag
	started := time.Now()
	if d != nil {
		d.fuseOperations.Add(1)
		d.writeOperations.Add(1)
		defer func() { d.writeNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	if off < 0 {
		h.node.FS.recordHandleError("write", h, syscall.EINVAL)
		return 0, syscall.EINVAL
	}
	if err := h.writeBuffered(ctx, data, off); err != nil {
		h.node.FS.recordHandleError("write", h, err)
		return 0, errno(err)
	}
	if d != nil {
		d.writeBytes.Add(int64(len(data)))
	}
	return uint32(len(data)), 0
}

// readAt snapshots mutable bytes and references under the handle lock, then
// releases it before backend fetch/decode. Decoded data is immutable and shared
// across handles rather than copied into a per-handle scratch buffer.
func (h *Handle) readAt(ctx context.Context, dest []byte, off int64) ([]byte, error) {
	result, err := h.readUnstagedResult(ctx, dest, off)
	if err != nil {
		return nil, err
	}
	defer result.Done()
	data, status := result.Bytes(dest)
	if !status.Ok() {
		return nil, syscall.Errno(status)
	}
	return data, nil
}

func (h *Handle) readUnstagedResult(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, error) {
	h.mu.Lock()
	data, ranges, err := h.planReadLocked(dest, off)
	h.mu.Unlock()
	if err != nil {
		closeReadRanges(ranges)
		return nil, err
	}
	result := fuse.ReadResultData(data)
	if len(ranges) == 0 {
		return result, nil
	}
	return h.finishReadResult(ctx, result, ranges, h.sequentialRead(off, len(data)))
}

func (h *Handle) planReadLocked(dest []byte, off int64) ([]byte, []readRange, error) {
	f := h.node.FS
	entry, _, err := f.namespace.GetChunk(h.node.Entry.Inode, -1)
	if err != nil {
		return nil, nil, err
	}
	if len(h.pending) > 0 || len(h.active) > 0 {
		entry.Size = h.entry.Size
	}
	if off >= entry.Size || len(dest) == 0 {
		return dest[:0], nil, nil
	}
	limit := int64(len(dest))
	if entry.Size-off < limit {
		limit = entry.Size - off
	}
	result := dest[:int(limit)]
	var ranges []readRange
	for len(result) > 0 {
		index, within := int(off/int64(f.splitter.Size)), int(off%int64(f.splitter.Size))
		count := f.splitter.Size - within
		if count > len(result) {
			count = len(result)
		}
		if pending := h.pending[index]; pending != nil {
			copyReadRange(result[:count], pending.raw, within)
		} else if active := h.active[index]; active != nil {
			copyReadRange(result[:count], active.raw, within)
		} else {
			_, ref, err := f.namespace.GetChunk(entry.Inode, index)
			if err != nil {
				return nil, ranges, err
			}
			if ref.Hash == "" {
				clear(result[:count])
			} else {
				ranges = append(ranges, readRange{dest: result[:count], within: within, index: index, ref: ref})
			}
		}
		result = result[count:]
		off += int64(count)
	}
	return dest[:int(limit)], ranges, nil
}

func (h *Handle) Flush(ctx context.Context) syscall.Errno {
	started := time.Now()
	if h.node.FS.diag != nil {
		h.node.FS.diag.fuseOperations.Add(1)
		h.node.FS.diag.flushOperations.Add(1)
		defer func() { h.node.FS.diag.flushNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	// FUSE FLUSH is a per-handle close barrier, not a durability request.
	// Queue dirty chunks here and leave completion/durability to Fsync or the
	// filesystem shutdown path so close-heavy sequential writes stay async.
	if err := h.schedulePending(ctx); err != nil {
		h.node.FS.recordHandleError("flush", h, err)
		return errno(err)
	}
	return 0
}

func (h *Handle) Fsync(ctx context.Context, _ uint32) syscall.Errno {
	started := time.Now()
	if h.node.FS.diag != nil {
		h.node.FS.diag.fuseOperations.Add(1)
		h.node.FS.diag.fsyncOperations.Add(1)
		defer func() { h.node.FS.diag.fsyncNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	var syncErr error
	if h.node.FS.staging != nil {
		syncErr = h.flushStaged(ctx, true, h.node.FS.syncBackend)
	} else {
		syncErr = h.flush(ctx)
	}
	if syncErr != nil {
		h.node.FS.recordHandleError("fsync", h, syncErr)
		return errno(syncErr)
	}
	if h.node.FS.staging != nil {
		return 0
	}
	if syncer, ok := h.node.FS.namespace.Store().Engine.(metadata.Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			h.node.FS.recordHandleError("fsync-metadata", h, err)
			return errno(err)
		}
	}
	return 0
}

func (h *Handle) Release(ctx context.Context) syscall.Errno {
	started := time.Now()
	if h.node.FS.diag != nil {
		h.node.FS.diag.fuseOperations.Add(1)
		h.node.FS.diag.releaseOperations.Add(1)
		defer func() { h.node.FS.diag.releaseNanos.Add(time.Since(started).Nanoseconds()) }()
	}
	if err := h.schedulePending(ctx); err != nil {
		h.node.FS.recordHandleError("release", h, err)
		return errno(err)
	}
	return 0
}

func (f *FileSystem) readAt(ctx context.Context, inode uint64, dest []byte, off int64) ([]byte, error) {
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
	if len(data) == 0 {
		return nil
	}
	entry, err := f.namespace.Get(inode)
	if err != nil {
		return err
	}
	if entry.Kind != metadata.KindFile {
		return syscall.EISDIR
	}
	if off > math.MaxInt64-int64(len(data)) {
		return errors.New("write offset overflows file size")
	}
	end := off + int64(len(data))
	newSize := entry.Size
	if end > newSize {
		newSize = end
	}
	if err := f.quota.grow(inode, newSize); err != nil {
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
			f.quota.reconcile(f.namespace.Snapshot())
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
		ref, err := f.chunks.Put(ctx, raw[:chunkEnd-start])
		releaseRawChunk(raw, mapped)
		if err != nil {
			f.quota.reconcile(f.namespace.Snapshot())
			return err
		}
		refs[index] = ref
	}
	entry.Size = newSize
	entry.Chunks = refs[:int((newSize+int64(f.splitter.Size)-1)/int64(f.splitter.Size))]
	entry.ModTime = time.Now().UTC()
	if err := f.namespace.Update(ctx, entry); err != nil {
		f.quota.reconcile(f.namespace.Snapshot())
		return err
	}
	return nil
}

func (f *FileSystem) resize(ctx context.Context, entry *metadata.Entry, size int64) error {
	if size < 0 {
		return errors.New("negative file size")
	}
	if size == entry.Size {
		return nil
	}
	if err := f.quota.set(entry.Inode, size); err != nil {
		return err
	}
	if size < entry.Size {
		count := int((size + int64(f.splitter.Size) - 1) / int64(f.splitter.Size))
		if count == 0 {
			entry.Chunks = nil
		} else {
			raw, err := f.readChunk(ctx, *entry, count-1)
			if err != nil {
				f.quota.reconcile(f.namespace.Snapshot())
				return err
			}
			lastSize := size - int64((count-1)*f.splitter.Size)
			ref, err := f.chunks.Put(ctx, raw[:lastSize])
			if err != nil {
				f.quota.reconcile(f.namespace.Snapshot())
				return err
			}
			entry.Chunks = append(append([]chunk.Ref(nil), entry.Chunks[:count-1]...), ref)
		}
	}
	entry.Size = size
	entry.ModTime = time.Now().UTC()
	return nil
}

func (f *FileSystem) readChunkForWrite(ctx context.Context, entry metadata.Entry, index int) ([]byte, bool, error) {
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

func (f *FileSystem) readChunk(ctx context.Context, entry metadata.Entry, index int) ([]byte, error) {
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

func fillEntry(out *fuse.EntryOut, entry metadata.Entry, ttl time.Duration) {
	fillAttr(&out.Attr, entry)
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
}

func fillAttr(out *fuse.Attr, entry metadata.Entry) {
	out.Ino = entry.Inode
	out.Size = uint64(entry.Size)
	out.Mode = typeMode(entry) | entry.Mode
	out.Nlink = 1
	out.Uid = entry.UID
	out.Gid = entry.GID
	if !entry.ModTime.IsZero() {
		out.Mtime = uint64(entry.ModTime.Unix())
		out.Mtimensec = uint32(entry.ModTime.Nanosecond())
	}
	out.Blksize = 4096
	out.Blocks = uint64((entry.Size + 511) / 512)
}

func typeMode(entry metadata.Entry) uint32 {
	if entry.Kind == metadata.KindDirectory {
		return syscall.S_IFDIR
	}
	return syscall.S_IFREG
}

func errno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	if errors.Is(err, ErrQuotaExceeded) {
		return syscall.ENOSPC
	}
	if errors.Is(err, backend.ErrNotFound) || errors.Is(err, metadata.ErrNotFound) {
		return syscall.ENOENT
	}
	if errors.Is(err, metadata.ErrExists) {
		return syscall.EEXIST
	}
	if errors.Is(err, metadata.ErrNotDirectory) {
		return syscall.ENOTDIR
	}
	if errors.Is(err, metadata.ErrNotEmpty) {
		return syscall.ENOTEMPTY
	}
	if errors.Is(err, metadata.ErrInvalidName) {
		return syscall.EINVAL
	}
	if errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	var systemErr syscall.Errno
	if errors.As(err, &systemErr) {
		return systemErr
	}
	return syscall.EIO
}

func mustEntry(entry metadata.Entry, err error) metadata.Entry {
	if err != nil {
		return metadata.Entry{}
	}
	return entry
}

var _ fusefs.InodeEmbedder = (*Node)(nil)
var _ fusefs.NodeLookuper = (*Node)(nil)
var _ fusefs.NodeGetattrer = (*Node)(nil)
var _ fusefs.NodeReaddirer = (*Node)(nil)
var _ fusefs.NodeOpendirer = (*Node)(nil)
var _ fusefs.NodeOpener = (*Node)(nil)
var _ fusefs.NodeCreater = (*Node)(nil)
var _ fusefs.NodeMkdirer = (*Node)(nil)
var _ fusefs.NodeUnlinker = (*Node)(nil)
var _ fusefs.NodeRmdirer = (*Node)(nil)
var _ fusefs.NodeRenamer = (*Node)(nil)
var _ fusefs.NodeSetattrer = (*Node)(nil)
var _ fusefs.FileReader = (*Handle)(nil)
var _ fusefs.FileWriter = (*Handle)(nil)
var _ fusefs.FileFlusher = (*Handle)(nil)
var _ fusefs.FileFsyncer = (*Handle)(nil)
var _ fusefs.FileReleaser = (*Handle)(nil)
