package afero

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	aferofs "github.com/spf13/afero"
)

// File is an application handle. Offsets and directory cursors belong to the
// handle; mutable file content belongs to the shared inode in FS.
type File struct {
	mu        sync.RWMutex
	fs        *FS
	shared    *openInode
	inode     uint64
	name      string
	flag      int
	offset    int64
	closed    bool
	dirPage   []meta.Entry
	dirOffset int
	dirCursor string
	dirEOF    bool
}

func (f *File) Name() string { return f.name }

func (f *File) ready() error {
	if f.closed {
		return os.ErrClosed
	}
	return f.fs.ready()
}

func fileError(op, name string, err error) error {
	if errors.Is(err, io.EOF) {
		return io.EOF
	}
	return pathError(op, name, err)
}

func (f *File) readable() error {
	if err := f.ready(); err != nil {
		return err
	}
	if f.flag&os.O_WRONLY != 0 {
		return syscall.EBADF
	}
	if f.shared.data == nil {
		return syscall.EISDIR
	}
	return nil
}

func (f *File) writable() error {
	if err := f.ready(); err != nil {
		return err
	}
	if f.flag&(os.O_WRONLY|os.O_RDWR) == 0 {
		return syscall.EBADF
	}
	if f.shared.data == nil {
		return syscall.EISDIR
	}
	return nil
}

func (f *File) readAt(data []byte, off int64) (int, error) {
	if err := f.readable(); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if len(data) == 0 {
		return 0, nil
	}
	n, err := f.shared.data.ReadAt(f.fs.ctx, data, off)
	if err != nil && f.fs.ctx.Err() != nil {
		err = f.fs.ctx.Err()
	}
	return n, err
}

func (f *File) Read(data []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shared.mu.RLock()
	defer f.shared.mu.RUnlock()
	n, err := f.readAt(data, f.offset)
	f.offset += int64(n)
	if n > 0 && errors.Is(err, io.EOF) {
		err = nil
	}
	return n, fileError("read", f.name, err)
}

func (f *File) ReadAt(data []byte, off int64) (int, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	f.shared.mu.RLock()
	defer f.shared.mu.RUnlock()
	n, err := f.readAt(data, off)
	return n, fileError("readat", f.name, err)
}

func (f *File) writeAt(data []byte, off int64) (int, error) {
	if err := f.writable(); err != nil {
		return 0, err
	}
	if off < 0 || off > math.MaxInt64-int64(len(data)) {
		return 0, os.ErrInvalid
	}
	if len(data) == 0 {
		return 0, nil
	}
	n, err := f.shared.data.WriteAt(f.fs.ctx, data, off)
	if err != nil && f.fs.ctx.Err() != nil {
		err = f.fs.ctx.Err()
	}
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil && f.flag&os.O_SYNC != 0 {
		err = f.shared.data.Sync(f.fs.ctx, f.fs.syncBackend)
	}
	return n, err
}

func (f *File) Write(data []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.flag&os.O_APPEND != 0 {
		f.shared.mu.Lock()
		defer f.shared.mu.Unlock()
	} else {
		f.shared.mu.RLock()
		defer f.shared.mu.RUnlock()
	}
	if err := f.writable(); err != nil {
		return 0, pathError("write", f.name, err)
	}
	if len(data) == 0 {
		return 0, nil
	}
	if f.flag&os.O_APPEND != 0 {
		if f.fs.storage.IsRemote() {
			appender, ok := f.shared.data.(core.AtomicAppender)
			if !ok {
				return 0, pathError("write", f.name, syscall.EOPNOTSUPP)
			}
			offset, n, err := appender.Append(f.fs.ctx, data)
			if n > 0 {
				f.offset = offset + int64(n)
			}
			if err == nil && n != len(data) {
				err = io.ErrShortWrite
			}
			if err == nil && f.flag&os.O_SYNC != 0 {
				err = f.shared.data.Sync(f.fs.ctx, f.fs.syncBackend)
			}
			return n, pathError("write", f.name, err)
		}
		entry, err := f.shared.data.Stat(f.fs.ctx)
		if err != nil {
			return 0, pathError("write", f.name, err)
		}
		f.offset = entry.Size
	}
	n, err := f.writeAt(data, f.offset)
	f.offset += int64(n)
	return n, pathError("write", f.name, err)
}

func (f *File) WriteAt(data []byte, off int64) (int, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	f.shared.mu.RLock()
	defer f.shared.mu.RUnlock()
	if err := f.writable(); err != nil {
		return 0, pathError("writeat", f.name, err)
	}
	if f.flag&os.O_APPEND != 0 {
		return 0, pathError("writeat", f.name, os.ErrInvalid)
	}
	n, err := f.writeAt(data, off)
	return n, pathError("writeat", f.name, err)
}

func (f *File) WriteString(value string) (int, error) { return f.Write([]byte(value)) }

func (f *File) Seek(offset int64, whence int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shared.mu.RLock()
	defer f.shared.mu.RUnlock()
	if err := f.ready(); err != nil {
		return 0, pathError("seek", f.name, err)
	}
	if f.shared.data == nil {
		if offset != 0 || whence != io.SeekStart {
			return 0, pathError("seek", f.name, os.ErrInvalid)
		}
		f.dirPage, f.dirOffset, f.dirCursor, f.dirEOF = nil, 0, "", false
		return 0, nil
	}
	var base int64
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		base = f.offset
	case io.SeekEnd:
		entry, err := f.shared.data.Stat(f.fs.ctx)
		if err != nil {
			return 0, pathError("seek", f.name, err)
		}
		base = entry.Size
	default:
		return 0, pathError("seek", f.name, os.ErrInvalid)
	}
	if offset < -base || offset > math.MaxInt64-base {
		return 0, pathError("seek", f.name, os.ErrInvalid)
	}
	f.offset = base + offset
	return f.offset, nil
}

func (f *File) Stat() (os.FileInfo, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	f.shared.mu.RLock()
	defer f.shared.mu.RUnlock()
	if err := f.ready(); err != nil {
		return nil, pathError("stat", f.name, err)
	}
	var entry meta.Entry
	var err error
	if f.shared.data != nil {
		entry, err = f.shared.data.Stat(f.fs.ctx)
	} else {
		entry, err = f.fs.storage.GetAttr(f.fs.ctx, f.inode)
	}
	if err != nil {
		return nil, pathError("stat", f.name, err)
	}
	return newInfo(entry, path.Base(filepath.ToSlash(f.name))), nil
}

func (f *File) Truncate(size int64) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	f.shared.mu.Lock()
	defer f.shared.mu.Unlock()
	if err := f.writable(); err != nil {
		return pathError("truncate", f.name, err)
	}
	if size < 0 {
		return pathError("truncate", f.name, os.ErrInvalid)
	}
	return pathError("truncate", f.name, f.shared.data.Truncate(f.fs.ctx, size))
}

func (f *File) Sync() error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	f.shared.mu.Lock()
	defer f.shared.mu.Unlock()
	if err := f.ready(); err != nil {
		return pathError("sync", f.name, err)
	}
	if f.shared.data == nil {
		return pathError("sync", f.name, f.fs.syncMetadata(f.fs.ctx))
	}
	return pathError("sync", f.name, f.shared.data.Sync(f.fs.ctx, f.fs.syncBackend))
}

// directoryItems is called with the handle lock held. Positive counts retain
// only one bounded metadata page; count<=0 explicitly asks for all remaining
// FileInfo values. Pages observe concurrent changes at separate read boundaries.
func (f *File) directoryItems(count int) ([]os.FileInfo, error) {
	if err := f.ready(); err != nil {
		return nil, err
	}
	if f.shared.data != nil {
		return nil, syscall.ENOTDIR
	}
	pageSize := f.fs.storage.DirectoryPageSize()
	items := make([]os.FileInfo, 0, min(max(count, 0), pageSize))
	for count <= 0 || len(items) < count {
		if f.dirOffset == len(f.dirPage) {
			if f.dirEOF {
				break
			}
			page, err := f.fs.storage.ReadDirectory(f.fs.ctx, f.inode, f.dirCursor, pageSize)
			if err != nil {
				return items, err
			}
			f.dirPage, f.dirOffset = page, 0
			if len(page) == 0 {
				f.dirEOF = true
				break
			}
			f.dirCursor = page[len(page)-1].Name
			f.dirEOF = len(page) < pageSize
		}
		entry := f.dirPage[f.dirOffset]
		name := entry.Name
		f.dirOffset++
		// Open application files may contain unflushed non-staged writes. Refresh
		// through the adapter, with no FS lock held across a database page read.
		f.fs.mu.Lock()
		entry, err := f.fs.statEntry(entry)
		f.fs.mu.Unlock()
		if errors.Is(err, meta.ErrNotFound) {
			continue
		}
		if err != nil {
			return items, err
		}
		if entry.Parent != f.inode || entry.Name != name {
			continue
		}
		items = append(items, newInfo(entry, name))
	}
	if len(items) == 0 && count > 0 {
		return nil, io.EOF
	}
	return items, nil
}

func (f *File) Readdir(count int) ([]os.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	items, err := f.directoryItems(count)
	return items, fileError("readdir", f.name, err)
}

func (f *File) Readdirnames(count int) ([]string, error) {
	items, err := f.Readdir(count)
	names := make([]string, len(items))
	for i, item := range items {
		names[i] = item.Name()
	}
	return names, err
}

func (f *File) ReadDir(count int) ([]fs.DirEntry, error) {
	items, err := f.Readdir(count)
	entries := make([]fs.DirEntry, len(items))
	for i, item := range items {
		entries[i] = fs.FileInfoToDirEntry(item)
	}
	return entries, err
}

func (f *File) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || f.fs.closed.Load() {
		f.closed = true
		return pathError("close", f.name, os.ErrClosed)
	}
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.closed.Load() {
		f.closed = true
		return pathError("close", f.name, os.ErrClosed)
	}
	if f.shared.refs == 1 {
		if err := f.fs.closeInode(f.fs.ctx, f.shared); err != nil {
			return pathError("close", f.name, err)
		}
		delete(f.fs.files, f.inode)
	} else if f.shared.data != nil && f.flag&(os.O_WRONLY|os.O_RDWR) != 0 {
		f.shared.mu.Lock()
		err := f.shared.data.Sync(f.fs.ctx, f.fs.syncBackend)
		f.shared.mu.Unlock()
		if err != nil {
			return pathError("close", f.name, err)
		}
	}
	f.shared.refs--
	f.closed = true
	return nil
}

var _ aferofs.File = (*File)(nil)
var _ fs.ReadDirFile = (*File)(nil)
