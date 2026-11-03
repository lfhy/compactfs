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
	dirLoaded bool
	dirItems  []os.FileInfo
	dirOffset int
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
		f.dirItems, f.dirOffset, f.dirLoaded = nil, 0, false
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
		entry, err = f.fs.storage.Attr(f.inode)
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

// directoryItems is called with the handle lock held. The first enumeration
// captures a sorted snapshot; Seek(0, io.SeekStart) starts a new enumeration.
func (f *File) directoryItems(count int) ([]os.FileInfo, error) {
	if err := f.ready(); err != nil {
		return nil, err
	}
	if f.shared.data != nil {
		return nil, syscall.ENOTDIR
	}
	if !f.dirLoaded {
		f.fs.mu.Lock()
		defer f.fs.mu.Unlock()
		if err := f.fs.ready(); err != nil {
			return nil, err
		}
		entries, err := f.fs.storage.Namespace().List(f.inode)
		if err != nil {
			return nil, err
		}
		items := make([]os.FileInfo, 0, len(entries))
		for _, entry := range entries {
			entry, err = f.fs.statEntry(entry)
			if err != nil {
				return nil, err
			}
			items = append(items, newInfo(entry, entry.Name))
		}
		f.dirItems, f.dirLoaded = items, true
	}
	remaining := len(f.dirItems) - f.dirOffset
	if remaining == 0 && count > 0 {
		return nil, io.EOF
	}
	if count <= 0 || count > remaining {
		count = remaining
	}
	items := make([]os.FileInfo, count)
	copy(items, f.dirItems[f.dirOffset:f.dirOffset+count])
	f.dirOffset += count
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
