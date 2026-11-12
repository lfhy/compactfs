// Package afero exports compactfs directly to Go applications as an afero.Fs.
// It owns its adapter and file handles, not the supplied shared storage engine.
package afero

import (
	"context"
	"errors"
	"math"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	aferofs "github.com/spf13/afero"
)

// Options controls the lifetime context and durability boundary of the adapter.
// Configure shared storage settings with fs/option in core.New; the adapter
// shares the engine and does not own or reconfigure it.
type Options struct {
	// Context is used for interface methods which cannot accept a context.
	// Nil means context.Background. Close the adapter before cancelling it.
	Context context.Context
	// SyncBackend makes File.Sync, File.Close and FS.Close wait for backend
	// persistence. The default confirms local raw data and metadata when a raw
	// cache is configured; without that cache all syncs wait for the backend.
	// A shared option.WithSyncBackend(true) also requires backend persistence.
	SyncBackend bool
}

// FS implements afero.Fs without a FUSE mount, kernel device or daemon. Use one
// FS per core.FileSystem, and share it (or afero wrappers around it) in the app.
// Relative and absolute paths address the same virtual root, not the host cwd.
type FS struct {
	storage     core.Access
	ctx         context.Context
	syncBackend bool
	mu          sync.Mutex
	files       map[uint64]*openInode
	closed      atomic.Bool
}

type openInode struct {
	mu        sync.RWMutex
	data      core.DataFile // nil for directories
	reference core.InodeReference
	refs      int  // protected by FS.mu
	closed    bool // protected by mu
}

// New adapts an existing storage engine. It accepts at most one Options value;
// omitting it selects a background context and local-cache durability.
func New(storage core.Access, options ...Options) (*FS, error) {
	if storage == nil {
		return nil, errors.New("compactfs storage engine is required")
	}
	if len(options) > 1 {
		return nil, errors.New("at most one afero Options value is allowed")
	}
	var config Options
	if len(options) == 1 {
		config = options[0]
	}
	if config.Context == nil {
		config.Context = context.Background()
	}
	return &FS{storage: storage, ctx: config.Context, syncBackend: config.SyncBackend, files: make(map[uint64]*openInode)}, nil
}

func (*FS) Name() string { return "compactfs" }

func (f *FS) Create(name string) (aferofs.File, error) {
	return f.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
}

func (f *FS) Open(name string) (aferofs.File, error) {
	return f.OpenFile(name, os.O_RDONLY, 0)
}

func (f *FS) OpenFile(name string, flag int, perm os.FileMode) (aferofs.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return nil, pathError("open", name, err)
	}
	clean, directory, err := cleanName(name)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	access := flag & (os.O_WRONLY | os.O_RDWR)
	writable := access == os.O_WRONLY || access == os.O_RDWR
	const allowed = os.O_WRONLY | os.O_RDWR | os.O_CREATE | os.O_EXCL | os.O_APPEND | os.O_TRUNC | os.O_SYNC | syscall.O_NOFOLLOW | syscall.O_DIRECTORY
	if access == os.O_WRONLY|os.O_RDWR || flag&^allowed != 0 || flag&os.O_TRUNC != 0 && !writable {
		return nil, pathError("open", name, os.ErrInvalid)
	}
	trailingDirectory := directory
	if flag&syscall.O_DIRECTORY != 0 {
		directory = true
	}
	if directory && !strings.HasSuffix(clean, "/") {
		clean += "/"
	}
	exclusive := flag&(os.O_CREATE|os.O_EXCL) == os.O_CREATE|os.O_EXCL
	resolved, err := core.ResolvePath(f.ctx, f.storage, clean, core.PathOptions{FollowFinal: !exclusive && (flag&syscall.O_NOFOLLOW == 0 || trailingDirectory), AllowMissingFinal: flag&os.O_CREATE != 0})
	entry := resolved.Entry
	created := false
	if err == nil && resolved.Missing {
		entry, err = f.storage.Create(f.ctx, resolved.Parent, resolved.Name, meta.KindFile, unixMode(perm), 0, 0)
		created = err == nil
	} else if err == nil && exclusive {
		err = os.ErrExist
	}
	if err == nil && entry.Kind == meta.KindSymlink {
		err = syscall.ELOOP
	}
	if err != nil {
		return nil, pathError("open", name, err)
	}
	if entry.Kind == meta.KindDirectory && (writable || flag&(os.O_CREATE|os.O_TRUNC|os.O_APPEND) != 0) {
		return nil, pathError("open", name, syscall.EISDIR)
	}
	if entry.Kind != meta.KindFile && entry.Kind != meta.KindDirectory {
		// Afero has no host-kernel endpoint for sockets or named pipes. Their
		// namespace attributes remain available through Stat and ReadDir.
		return nil, pathError("open", name, syscall.EINVAL)
	}
	shared := f.files[entry.Inode]
	if shared == nil {
		shared = &openInode{}
		if entry.Kind == meta.KindFile {
			shared.data, err = f.storage.OpenData(f.ctx, entry.Inode)
			if err != nil {
				if created {
					err = errors.Join(err, f.storage.Remove(f.ctx, entry.Inode))
				}
				return nil, pathError("open", name, err)
			}
		} else if provider, ok := f.storage.(core.InodeRetainer); ok {
			shared.reference, err = provider.RetainInode(f.ctx, entry.Inode)
			if err != nil {
				return nil, pathError("open", name, err)
			}
		}
	}
	if flag&os.O_TRUNC != 0 {
		shared.mu.Lock()
		err = shared.data.Truncate(f.ctx, 0)
		shared.mu.Unlock()
		if err != nil {
			return nil, pathError("open", name, err)
		}
	}
	shared.refs++
	f.files[entry.Inode] = shared
	return &File{fs: f, shared: shared, inode: entry.Inode, name: name, flag: flag}, nil
}

func (f *FS) Mkdir(name string, perm os.FileMode) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return pathError("mkdir", name, err)
	}
	clean, _, err := cleanName(name)
	if err == nil && clean == "/" {
		err = os.ErrExist
	}
	if err == nil {
		var parent meta.Entry
		var base string
		parent, base, err = f.parent(clean)
		if err == nil {
			_, err = f.storage.Create(f.ctx, parent.Inode, base, meta.KindDirectory, unixMode(perm), 0, 0)
		}
	}
	return pathError("mkdir", name, err)
}

func (f *FS) MkdirAll(name string, perm os.FileMode) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return pathError("mkdir", name, err)
	}
	clean, _, err := cleanName(name)
	if err != nil {
		return pathError("mkdir", name, err)
	}
	current := ""
	for _, component := range splitPath(clean) {
		if component == "" {
			continue
		}
		current += "/" + component
		entry, lookupErr := f.lookup(current, true)
		if errors.Is(lookupErr, meta.ErrNotFound) {
			parent, base, parentErr := f.parent(current)
			if parentErr != nil {
				return pathError("mkdir", name, parentErr)
			}
			entry, lookupErr = f.storage.Create(f.ctx, parent.Inode, base, meta.KindDirectory, unixMode(perm), 0, 0)
		}
		if lookupErr != nil {
			return pathError("mkdir", name, lookupErr)
		}
		if entry.Kind != meta.KindDirectory {
			return pathError("mkdir", name, syscall.ENOTDIR)
		}
	}
	return nil
}

func (f *FS) Stat(name string) (os.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return nil, pathError("stat", name, err)
	}
	clean, directory, err := cleanName(name)
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	entry, err := f.lookup(clean, directory)
	if err == nil {
		entry, err = f.statEntry(entry)
	}
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	return newInfo(entry, path.Base(clean)), nil
}

func (f *FS) statEntry(entry meta.Entry) (meta.Entry, error) {
	parent, name := entry.Parent, entry.Name
	var attr meta.Entry
	var err error
	if shared := f.files[entry.Inode]; shared != nil && shared.data != nil {
		shared.mu.RLock()
		defer shared.mu.RUnlock()
		attr, err = shared.data.Stat(f.ctx)
	} else {
		attr, err = f.storage.GetAttr(f.ctx, entry.Inode)
	}
	attr.Parent, attr.Name = parent, name
	return attr, err
}

func (f *FS) Remove(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return pathError("remove", name, err)
	}
	clean, directory, err := cleanName(name)
	if err == nil {
		var entry meta.Entry
		entry, err = f.lookupNoFollow(clean, directory)
		if err == nil {
			if entry.Inode == 1 {
				err = syscall.EBUSY
			} else {
				err = f.storage.Unlink(f.ctx, entry.Parent, entry.Name, meta.UnlinkAny)
			}
		}
	}
	return pathError("remove", name, err)
}

func (f *FS) RemoveAll(name string) error {
	if name == "" {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return pathError("removeall", name, err)
	}
	clean, directory, err := cleanName(name)
	var entry meta.Entry
	if err == nil {
		entry, err = f.lookupNoFollow(clean, directory)
	}
	if errors.Is(err, meta.ErrNotFound) {
		return nil
	}
	if err != nil {
		return pathError("removeall", name, err)
	}
	var entries []meta.Entry
	var collect func(meta.Entry) error
	collect = func(entry meta.Entry) error {
		if err := f.ctx.Err(); err != nil {
			return err
		}
		if entry.Kind == meta.KindDirectory {
			cursor := ""
			for {
				children, err := f.storage.ReadDirectory(f.ctx, entry.Inode, cursor, f.storage.DirectoryPageSize())
				if err != nil {
					return err
				}
				if len(children) == 0 {
					break
				}
				for _, child := range children {
					if err := collect(child); err != nil {
						return err
					}
				}
				cursor = children[len(children)-1].Name
			}
		}
		if entry.Inode != 1 {
			entries = append(entries, entry)
		}
		return nil
	}
	if err := collect(entry); err != nil {
		return pathError("removeall", name, err)
	}
	for _, entry := range entries {
		if err := f.storage.Unlink(f.ctx, entry.Parent, entry.Name, meta.UnlinkAny); err != nil {
			return pathError("removeall", name, err)
		}
	}
	return nil
}

func (f *FS) Rename(oldname, newname string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	wrap := func(err error) error {
		if err == nil {
			return nil
		}
		return &os.LinkError{Op: "rename", Old: oldname, New: newname, Err: storageError(err)}
	}
	if err := f.ready(); err != nil {
		return wrap(err)
	}
	oldclean, olddir, err := cleanName(oldname)
	if err != nil {
		return wrap(err)
	}
	newclean, newdir, err := cleanName(newname)
	if err != nil {
		return wrap(err)
	}
	source, err := f.lookupNoFollow(oldclean, olddir)
	if err != nil {
		return wrap(err)
	}
	parent, base, err := f.parent(newclean)
	if err != nil {
		return wrap(err)
	}
	target, targetErr := f.lookupNoFollow(newclean, newdir)
	if targetErr != nil && !errors.Is(targetErr, meta.ErrNotFound) {
		return wrap(targetErr)
	}
	if targetErr == nil && target.Inode == source.Inode {
		return nil
	}
	if newdir && source.Kind != meta.KindDirectory {
		return wrap(syscall.ENOTDIR)
	}
	if shared := f.files[source.Inode]; shared != nil && shared.data != nil {
		shared.mu.Lock()
		defer shared.mu.Unlock()
		if _, err := shared.data.SetAttr(f.ctx, core.AttrUpdate{}); err != nil {
			return wrap(err)
		}
	}
	return wrap(f.storage.RenameEntry(f.ctx, source.Parent, source.Name, parent.Inode, base))
}

// Link adds a name for the same inode. The afero.Fs interface itself has no
// hard-link operation; applications can call this method on *FS.
func (f *FS) Link(oldname, newname string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	wrap := func(err error) error {
		if err == nil {
			return nil
		}
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: storageError(err)}
	}
	if err := f.ready(); err != nil {
		return wrap(err)
	}
	oldclean, olddir, err := cleanName(oldname)
	if err != nil {
		return wrap(err)
	}
	source, err := f.lookupNoFollow(oldclean, olddir)
	if err != nil {
		return wrap(err)
	}
	newclean, newdir, err := cleanName(newname)
	if err != nil {
		return wrap(err)
	}
	if newdir {
		return wrap(syscall.ENOTDIR)
	}
	parent, base, err := f.parent(newclean)
	if err != nil {
		return wrap(err)
	}
	_, err = f.storage.Link(f.ctx, source.Inode, parent.Inode, base)
	return wrap(err)
}

func (f *FS) setAttr(op, name string, update core.AttrUpdate) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return pathError(op, name, err)
	}
	clean, directory, err := cleanName(name)
	if err == nil {
		var entry meta.Entry
		entry, err = f.lookup(clean, directory)
		if err == nil {
			if shared := f.files[entry.Inode]; shared != nil && shared.data != nil {
				shared.mu.Lock()
				_, err = shared.data.SetAttr(f.ctx, update)
				shared.mu.Unlock()
			} else {
				_, err = f.storage.SetAttr(f.ctx, entry.Inode, update)
			}
		}
	}
	return pathError(op, name, err)
}

func (f *FS) Chmod(name string, mode os.FileMode) error {
	value := unixMode(mode)
	return f.setAttr("chmod", name, core.AttrUpdate{Mode: &value})
}

func (f *FS) Chown(name string, uid, gid int) error {
	if uid < -1 || gid < -1 || int64(uid) > math.MaxUint32 || int64(gid) > math.MaxUint32 {
		return pathError("chown", name, os.ErrInvalid)
	}
	var update core.AttrUpdate
	if uid != -1 {
		value := uint32(uid)
		update.UID = &value
	}
	if gid != -1 {
		value := uint32(gid)
		update.GID = &value
	}
	return f.setAttr("chown", name, update)
}

// Chtimes updates access and modification time; reads use noatime semantics.
func (f *FS) Chtimes(name string, atime, mtime time.Time) error {
	return f.setAttr("chtimes", name, core.AttrUpdate{AccessTime: &atime, ModTime: &mtime})
}

// Sync drains open files and background uploads to the backend. Concurrent
// writers should be stopped if the application needs a stable global snapshot.
func (f *FS) Sync(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed.Load() {
		return pathError("sync", "/", os.ErrClosed)
	}
	for _, shared := range f.files {
		if shared.data == nil {
			continue
		}
		shared.mu.Lock()
		err := shared.data.Sync(ctx, true)
		shared.mu.Unlock()
		if err != nil {
			return pathError("sync", "/", err)
		}
	}
	if f.storage.HasWriteback() {
		return pathError("sync", "/", f.storage.Sync(ctx))
	}
	return pathError("sync", "/", f.syncMetadata(ctx))
}

func (f *FS) closeInode(ctx context.Context, shared *openInode) error {
	shared.mu.Lock()
	defer shared.mu.Unlock()
	if shared.closed {
		return nil
	}
	if shared.data != nil {
		var err error
		if f.syncBackend {
			err = shared.data.Close(ctx)
		} else {
			err = shared.data.CloseLocal(ctx)
		}
		if err != nil {
			return err
		}
	}
	if shared.reference != nil {
		if err := shared.reference.Close(ctx); err != nil {
			return err
		}
	}
	shared.closed = true
	return nil
}

// Close invalidates adapter handles and synchronizes the configured durability
// boundary. It does not close the supplied engine, caches, metadata or worker.
// Failed syncs remain retryable by calling Close again.
func (f *FS) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed.Store(true)
	var result error
	for inode, shared := range f.files {
		if err := f.closeInode(f.ctx, shared); err != nil {
			result = errors.Join(result, err)
		} else {
			delete(f.files, inode)
		}
	}
	if result == nil && f.syncBackend && f.storage.HasWriteback() {
		result = f.storage.Sync(f.ctx)
	}
	result = errors.Join(result, f.syncMetadata(f.ctx))
	return pathError("close", "/", result)
}

var _ aferofs.Fs = (*FS)(nil)

// LstatIfPossible reports the link itself; all intermediate links are resolved.
func (f *FS) LstatIfPossible(name string) (os.FileInfo, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return nil, true, pathError("lstat", name, err)
	}
	clean, directory, err := cleanName(name)
	if err != nil {
		return nil, true, pathError("lstat", name, err)
	}
	var entry meta.Entry
	if directory {
		entry, err = f.lookup(clean, true)
	} else {
		entry, err = f.lookupNoFollow(clean, false)
	}
	if err == nil {
		entry, err = f.statEntry(entry)
	}
	if err != nil {
		return nil, true, pathError("lstat", name, err)
	}
	return newInfo(entry, path.Base(clean)), true, nil
}

// SymlinkIfPossible stores oldname verbatim as a target within this volume.
func (f *FS) SymlinkIfPossible(oldname, newname string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	wrap := func(err error) error {
		if err == nil {
			return nil
		}
		return &os.LinkError{Op: "symlink", Old: oldname, New: newname, Err: storageError(err)}
	}
	if err := f.ready(); err != nil {
		return wrap(err)
	}
	clean, directory, err := cleanName(newname)
	if err != nil {
		return wrap(err)
	}
	if directory {
		if _, err := f.lookup(clean, true); err == nil {
			return wrap(os.ErrExist)
		} else {
			return wrap(err)
		}
	}
	parent, base, err := f.parent(clean)
	if err != nil {
		return wrap(err)
	}
	_, err = f.storage.Symlink(f.ctx, parent.Inode, base, oldname, 0, 0)
	return wrap(err)
}

func (f *FS) ReadlinkIfPossible(name string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.ready(); err != nil {
		return "", pathError("readlink", name, err)
	}
	clean, directory, err := cleanName(name)
	if err != nil {
		return "", pathError("readlink", name, err)
	}
	var entry meta.Entry
	if directory {
		entry, err = f.lookup(clean, true)
	} else {
		entry, err = f.lookupNoFollow(clean, false)
	}
	if err != nil {
		return "", pathError("readlink", name, err)
	}
	target, err := f.storage.Readlink(f.ctx, entry.Inode)
	return target, pathError("readlink", name, err)
}

var _ aferofs.Symlinker = (*FS)(nil)
