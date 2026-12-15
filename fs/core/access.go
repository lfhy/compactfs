package core

import (
	"context"
	"syscall"

	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

// Access is the shared storage boundary used by all exports. Implementations
// own namespace transactions and durability; adapters never open metadata KV
// transactions or maintain a second authoritative namespace.
type Access interface {
	VolumeID() string
	Format() fsformat.Volume
	IsRemote() bool
	ChunkSize() int
	DirectoryPageSize() int
	HasWriteback() bool
	GetAttr(context.Context, uint64) (meta.Entry, error)
	// Lookup returns current inode attributes, including pending writes, with
	// the requested dentry's parent/name. Chunks are never included.
	Lookup(context.Context, uint64, string) (meta.Entry, error)
	Create(context.Context, uint64, string, meta.Kind, uint32, uint32, uint32) (meta.Entry, error)
	CreateDevice(context.Context, uint64, string, meta.Kind, uint32, uint32, uint32, uint32) (meta.Entry, error)
	Link(context.Context, uint64, uint64, string) (meta.Entry, error)
	Symlink(context.Context, uint64, string, string, uint32, uint32) (meta.Entry, error)
	Readlink(context.Context, uint64) (string, error)
	// Xattrs belong to the inode and share its persistence/namespace boundary.
	// Names and values are opaque bytes; ListXattr returns sorted NUL-terminated names.
	GetXattr(context.Context, uint64, string) ([]byte, error)
	ListXattr(context.Context, uint64) ([]byte, error)
	SetXattr(context.Context, uint64, string, []byte, uint32) error
	RemoveXattr(context.Context, uint64, string) error
	Unlink(context.Context, uint64, string, meta.UnlinkKind) error
	RenameEntry(context.Context, uint64, string, uint64, string) error
	RenameEntryFlags(context.Context, uint64, string, uint64, string, meta.RenameFlags) error
	ReadDirectory(context.Context, uint64, string, int) ([]meta.Entry, error)
	OpenData(context.Context, uint64) (DataFile, error)
	CreateData(context.Context, uint64, string, int64) (DataFile, error)
	SetAttr(context.Context, uint64, AttrUpdate) (meta.Entry, error)
	Remove(context.Context, uint64) error
	Rename(context.Context, uint64, uint64, string) error
	EnsureBlockGeometry(context.Context, uint64, int64, bool) error
	Sync(context.Context) error
	SyncMetadata(context.Context) error
}

// ForegroundWriteActivity is an optional local scheduling hint for an export
// that receives a write body before calling DataFile.WriteAt. Implementations
// must return an idempotent release function. This never admits, orders or
// acknowledges a write; it only lets a raw writeback scheduler keep its
// background replacement workers behind an in-flight foreground transfer.
type ForegroundWriteActivity interface {
	BeginForegroundWrite() func()
}

// DataFile owns an open inode. Read results retain their buffers/descriptors
// until Done; Close and CloseLocal retain the established durability boundary.
// Flush and Release only schedule pending writes, as required by FUSE, while
// Fsync confirms the filesystem's configured minimum boundary.
type DataFile interface {
	Inode() uint64
	Stat(context.Context) (meta.Entry, error)
	SetAttr(context.Context, AttrUpdate) (meta.Entry, error)
	Truncate(context.Context, int64) error
	Read(context.Context, []byte, int64) (ReadResult, syscall.Errno)
	ReadAt(context.Context, []byte, int64) (int, error)
	WriteAt(context.Context, []byte, int64) (int, error)
	Sync(context.Context, bool) error
	Discard(context.Context, int64, int64) error
	Flush(context.Context) syscall.Errno
	Fsync(context.Context) syscall.Errno
	Release(context.Context) syscall.Errno
	Close(context.Context) error
	CloseLocal(context.Context) error
}

// AtomicAppender is an optional DataFile capability. It publishes p as one
// contiguous write at the authoritative EOF and returns its starting offset.
// Implementations may impose a maximum request size. An error with an unknown
// outcome (for example a lost reply) must not be blindly retried.
type AtomicAppender interface {
	Append(ctx context.Context, p []byte) (offset int64, n int, err error)
}

func (f *FileSystem) VolumeID() string { return f.namespace.VolumeID() }
func (f *FileSystem) IsRemote() bool   { return false }

func (f *FileSystem) GetAttr(ctx context.Context, inode uint64) (meta.Entry, error) {
	if err := ctx.Err(); err != nil {
		return meta.Entry{}, err
	}
	return f.Attr(inode)
}

func (f *FileSystem) Lookup(ctx context.Context, parent uint64, name string) (meta.Entry, error) {
	if err := ctx.Err(); err != nil {
		return meta.Entry{}, err
	}
	entry, err := f.namespace.LookupAttr(parent, name)
	if err != nil {
		return meta.Entry{}, err
	}
	// LookupAttr already contains the complete current value when there is no
	// staging state and no open file can contribute pending size/time. Keep the
	// common closed-file path inline so READDIRPLUS does not call the more
	// general currentAttr combiner for every entry.
	if f.staging == nil && entry.Kind == meta.KindFile && f.openHandleCount.Load() == 0 {
		return entry, nil
	}
	attr, err := f.currentAttr(entry)
	if err != nil {
		return meta.Entry{}, err
	}
	attr.Parent, attr.Name = entry.Parent, entry.Name
	return attr, nil
}

func (f *FileSystem) Create(ctx context.Context, parent uint64, name string, kind meta.Kind, mode, uid, gid uint32) (meta.Entry, error) {
	return f.namespace.Create(ctx, parent, name, kind, mode, uid, gid)
}

func (f *FileSystem) ReadDirectory(ctx context.Context, parent uint64, cursor string, limit int) ([]meta.Entry, error) {
	entries, err := f.namespace.ReadDirPage(ctx, parent, cursor, limit)
	if err != nil {
		return nil, err
	}
	// Namespace entries already contain the complete current attributes when
	// there is no staging state and no open handle can contribute pending
	// size/time. Keep the directory page on the same closed-file fast path as
	// Lookup; the loop below remains necessary while any handle is live.
	if f.staging == nil && f.openHandleCount.Load() == 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return entries, nil
	}
	for i, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		attr, err := f.currentAttr(entry)
		if err != nil {
			return nil, err
		}
		// Mutable state is shared by inode, while a directory page identifies
		// the actual alias traversed, rather than its canonical name.
		attr.Parent, attr.Name = entry.Parent, entry.Name
		entries[i] = attr
	}
	return entries, nil
}

func (f *FileSystem) OpenData(ctx context.Context, inode uint64) (DataFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := f.Open(inode)
	if err != nil {
		return nil, err
	}
	return &File{h: h}, nil
}

// OpenCreatedData registers the first handle for a freshly created regular
// file. The caller already owns the authoritative Entry returned by Create,
// so avoid re-reading the inode from the namespace before taking the same
// topology/open gates used by Open. This is an optional local fast path; the
// shared Access interface intentionally keeps OpenData as its only contract.
func (f *FileSystem) OpenCreatedData(ctx context.Context, entry meta.Entry) (DataFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if entry.Inode == 0 {
		return nil, meta.ErrNotFound
	}
	if err := regularFileError(entry.Kind); err != nil {
		return nil, err
	}
	gate := &f.openGates[entry.Inode%uint64(len(f.openGates))]
	gate.Lock()
	defer gate.Unlock()
	f.topologyMu.RLock()
	defer f.topologyMu.RUnlock()
	f.openMu.Lock()
	defer f.openMu.Unlock()
	if f.openHandles == nil {
		f.openHandles = make(map[uint64]*Handle)
	}
	h := f.openHandles[entry.Inode]
	if h == nil {
		h = &Handle{fs: f, inode: entry.Inode, name: entry.Name}
		f.openHandleCount.Add(1)
		f.openHandles[entry.Inode] = h
	}
	h.refs++
	return &File{h: h}, nil
}

func (f *FileSystem) CreateData(ctx context.Context, parent uint64, name string, size int64) (DataFile, error) {
	return f.CreateFile(ctx, parent, name, size)
}

func (f *FileSystem) SyncMetadata(ctx context.Context) error {
	if f.orphansPending.Load() {
		if err := f.reapOrphans(ctx); err != nil {
			return err
		}
	}
	if syncer, ok := f.namespace.Store().Engine.(meta.Syncer); ok {
		return syncer.Sync(ctx)
	}
	return ctx.Err()
}

// Read leaves ownership of the immutable result with the caller. Holding the
// File lock is only necessary while constructing it, not while sending it.
func (f *File) Read(ctx context.Context, dest []byte, off int64) (ReadResult, syscall.Errno) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return nil, syscall.EBADF
	}
	return f.h.Read(ctx, dest, off)
}

// ReadBorrowed is an optional read path for reply writers. A borrowed result
// exposes shared immutable bytes; the caller must not modify them and must
// call Done after the last use. Other results have the same ownership as Read.
// Read and ReadAt keep their usual destination-buffer behavior.
func (f *File) ReadBorrowed(ctx context.Context, dest []byte, off int64) (ReadResult, syscall.Errno) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return nil, syscall.EBADF
	}
	return f.h.read(ctx, dest, off, true)
}

func (f *File) Flush(ctx context.Context) syscall.Errno {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return syscall.EBADF
	}
	return f.h.Flush(ctx)
}

func (f *File) Fsync(ctx context.Context) syscall.Errno {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return syscall.EBADF
	}
	return f.h.Fsync(ctx)
}

func (f *File) Release(ctx context.Context) syscall.Errno {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0
	}
	if status := f.h.Release(ctx); status != 0 {
		return status
	}
	f.closed = true
	return 0
}

var _ Access = (*FileSystem)(nil)
var _ DataFile = (*File)(nil)
