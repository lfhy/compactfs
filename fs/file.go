package fs

import (
	"context"
	"errors"
	"io"
	"sync"
	"syscall"

	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/metadata"
)

// File exposes the shared chunk/cache/writeback engine without a FUSE mount.
// Share one File between users of an inode so unstaged writes remain coherent.
// The owner must stop using the File before closing its FileSystem.
type File struct {
	mu     sync.RWMutex
	h      *Handle
	closed bool
}

func (f *FileSystem) ChunkSize() int { return f.splitter.Size }

// Namespace is the authoritative metadata view shared by storage frontends.
func (f *FileSystem) Namespace() *metadata.Namespace { return f.namespace }

func (f *FileSystem) OpenFile(ctx context.Context, parent uint64, name string) (*File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entry, err := f.namespace.Lookup(parent, name)
	if err != nil {
		return nil, err
	}
	if entry.Kind != metadata.KindFile {
		return nil, syscall.EISDIR
	}
	return &File{h: &Handle{node: &Node{FS: f, Entry: entry}}}, nil
}

// CreateFile creates a sparse file: unwritten ranges do not allocate chunks.
func (f *FileSystem) CreateFile(ctx context.Context, parent uint64, name string, size int64) (*File, error) {
	if size < 0 {
		return nil, syscall.EINVAL
	}
	entry, err := f.namespace.Create(ctx, parent, name, metadata.KindFile, 0o600, 0, 0)
	if err != nil {
		return nil, err
	}
	if err := f.quota.set(entry.Inode, size); err != nil {
		_ = f.namespace.Remove(ctx, entry.Inode)
		return nil, err
	}
	_, err = f.namespace.Modify(ctx, entry.Inode, func(e *metadata.Entry) error { e.Size = size; return nil })
	if err != nil {
		_ = f.namespace.Remove(ctx, entry.Inode)
		f.quota.reconcile(f.namespace.Snapshot())
		return nil, err
	}
	return f.OpenFile(ctx, parent, name)
}

func (f *File) Inode() uint64 { return f.h.node.Entry.Inode }

func (f *File) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, errors.New("file is closed")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	result, status := f.h.Read(ctx, p, off)
	if status != 0 {
		return 0, status
	}
	defer result.Done()
	data, code := result.Bytes(p)
	if !code.Ok() {
		return 0, syscall.Errno(code)
	}
	n := copy(p, data)
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *File) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, errors.New("file is closed")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, status := f.h.Write(ctx, p, off)
	if status != 0 {
		return int(n), status
	}
	return int(n), nil
}

// Sync makes all writes on this shared file durable. backend=false may stop
// at recoverable local raw storage; backend=true also waits for encoding/upload.
func (f *File) Sync(ctx context.Context, backend bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errors.New("file is closed")
	}
	return f.sync(ctx, backend)
}

func (f *File) sync(ctx context.Context, backend bool) error {
	engine := f.h.node.FS
	if engine.staging != nil {
		return f.h.flushStaged(ctx, true, backend)
	}
	if err := f.h.flush(ctx); err != nil {
		return err
	}
	if s, ok := engine.namespace.Store().Engine.(metadata.Syncer); ok {
		return s.Sync(ctx)
	}
	return nil
}

// Discard makes a range read as zero. Whole chunks lose their mappings;
// partial chunks retain bytes outside the discarded range. It never deletes
// shared immutable backend objects. Durability is established by Sync.
func (f *File) Discard(ctx context.Context, off, length int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || off < 0 || length < 0 {
		return syscall.EINVAL
	}
	if length == 0 {
		return nil
	}
	h := f.h
	engine := h.node.FS
	// Finish local raw publications before removing refs. Background encoders
	// replace refs with compare-and-swap, so they cannot resurrect a hole.
	if err := f.sync(ctx, false); err != nil {
		return err
	}
	entry, _, err := engine.namespace.GetChunk(f.Inode(), -1)
	if err != nil {
		return err
	}
	if off > entry.Size || length > entry.Size-off {
		return syscall.EINVAL
	}
	cs := int64(engine.splitter.Size)
	end := off + length
	first := off / cs
	if off%cs != 0 {
		first++
	}
	last := end / cs
	if end == entry.Size && end%cs != 0 {
		last++ // a full final short chunk can also be discarded
	}
	if last > first {
		retired, err := engine.namespace.ClearChunks(ctx, entry.Inode, int(first), int(last-first))
		if err != nil {
			return err
		}
		for _, ref := range retired {
			engine.retireStaged(ref)
		}
		if engine.staging == nil {
			h.mu.Lock()
			for i := int(first); i < int(last) && i < len(h.entry.Chunks); i++ {
				h.entry.Chunks[i] = chunk.Ref{}
			}
			h.mu.Unlock()
		}
	}
	// At most two partial chunks need a read/modify/write. A range wholly
	// inside one chunk is handled once by the first branch.
	if off < end && (off%cs != 0 || first >= last) {
		to := end
		if boundary := (off/cs + 1) * cs; to > boundary {
			to = boundary
		}
		if err := h.writeBuffered(ctx, make([]byte, int(to-off)), off); err != nil {
			return err
		}
		off = to
	}
	if end%cs != 0 && end != entry.Size && off < end && end/cs >= first {
		start := end / cs * cs
		if start < off {
			start = off
		}
		return h.writeBuffered(ctx, make([]byte, int(end-start)), start)
	}
	return nil
}

// Close waits for backend persistence. A failed close may be retried.
func (f *File) Close(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	if err := f.sync(ctx, true); err != nil {
		return err
	}
	f.closed = true
	return nil
}
