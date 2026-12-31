package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/lfhy/compactfs/utils"
)

// Local stores backend objects in a directory. Writes are staged on the
// destination filesystem and published atomically.
type Local struct {
	Root           string
	directories    sync.Map // directories whose complete ancestor chain is durable
	directorySyncs sync.Map // per-object-directory durable publication generations
}

type directorySyncBatch struct {
	done chan struct{}
	err  error
}

// directorySync coalesces directory barriers only after callers have linked or
// renamed their object. A sync in progress captures one generation; arrivals
// during that syscall wait for the next generation so a caller never treats an
// uncertain directory write as durable.
type directorySync struct {
	mu        sync.Mutex
	requested uint64
	durable   uint64
	active    *directorySyncBatch
}

func (d *directorySync) sync(syncFn func() error) error {
	d.mu.Lock()
	d.requested++
	ticket := d.requested
	for {
		if d.durable >= ticket {
			d.mu.Unlock()
			return nil
		}
		if batch := d.active; batch != nil {
			d.mu.Unlock()
			<-batch.done
			if batch.err != nil {
				return batch.err
			}
			d.mu.Lock()
			continue
		}
		through := d.requested
		batch := &directorySyncBatch{done: make(chan struct{})}
		d.active = batch
		d.mu.Unlock()
		err := syncFn()
		d.mu.Lock()
		if err == nil {
			d.durable = through
		}
		batch.err = err
		d.active = nil
		close(batch.done)
		d.mu.Unlock()
		return err
	}
}

func NewLocal(root string) (*Local, error) {
	if root == "" {
		return nil, errors.New("local backend root is empty")
	}
	if err := utils.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create local backend root: %w", err)
	}
	return &Local{Root: root}, nil
}

type localPublication uint8

const (
	localReplace localPublication = iota
	localImmutable
	// 描述符链接受限时只回退到命名暂存，仍须使用不可覆盖的发布方式。
	localNamedImmutable
)

func (b *Local) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, localReplace)
}

func (b *Local) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, localImmutable)
}

func (b *Local) put(ctx context.Context, key string, r io.Reader, size int64, mode localPublication) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	// 新分片先准备临时文件。首次对象同步可以一并刷出目录元数据，
	// 随后仍逐级确认目录，确认成功前不允许最终名称对外可见。
	directory := filepath.Dir(name)
	_, durable := b.directories.Load(directory)
	if !durable {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			return fmt.Errorf("create object directory: %w", err)
		}
	}
	tmp, pin, err := createLocalStage(directory, mode == localImmutable)
	if errors.Is(err, os.ErrNotExist) {
		if directory, err = b.recreateObjectDirectory(directory); err != nil {
			return err
		}
		durable = true // 目录丢失后的恢复路径已完成全部同步。
		tmp, pin, err = createLocalStage(directory, mode == localImmutable)
	}
	if err != nil {
		return fmt.Errorf("create object temporary file: %w", err)
	}
	tmpName := tmp.Name()
	clean := pin == nil
	defer func() {
		_ = tmp.Close()
		if pin != nil {
			_ = pin.Close()
		}
		if clean {
			_ = os.Remove(tmpName)
		}
	}()

	written, err := io.Copy(tmp, r)
	if err != nil {
		return fmt.Errorf("write object %q: %w", key, err)
	}
	if size >= 0 && written != size {
		return fmt.Errorf("object %q size mismatch: wrote=%d expected=%d", key, written, size)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync object %q: %w", key, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close object %q: %w", key, err)
	}
	if !durable {
		if err := b.confirmObjectDirectory(directory); err != nil {
			return err
		}
	}
	// 发布前可以取消；一旦名称可见，必须走完原来的目录同步。
	if err := ctx.Err(); err != nil {
		return err
	}
	if mode != localReplace {
		if pin != nil {
			var handled bool
			handled, err = linkOpenFile(pin, name)
			if !handled {
				// 原输入可能不可重放；独立的只读句柄偏移仍为零。
				return b.put(ctx, key, pin, written, localNamedImmutable)
			}
		} else {
			err = os.Link(tmpName, name)
		}
		if errors.Is(err, os.ErrExist) {
			if err := b.syncDirectory(directory); err != nil {
				return err
			}
			return ErrExists
		} else if err != nil {
			if unsupportedLink(err) {
				return fmt.Errorf("%w: %v", ErrNotSupported, err)
			}
			return fmt.Errorf("publish object %q: %w", key, err)
		}
		if pin == nil {
			if err := os.Remove(tmpName); err != nil {
				return errors.Join(err, b.syncDirectory(directory))
			}
		}
	} else if err := os.Rename(tmpName, name); err != nil {
		return fmt.Errorf("commit object %q: %w", key, err)
	}
	clean = false
	return b.syncDirectory(directory)
}

// 命名暂存仍供覆盖写和不支持无名文件的卷使用，文件与目标保持同一目录。
func createLocalStage(directory string, unnamed bool) (*os.File, *os.File, error) {
	if unnamed {
		if f, pin, err := openUnnamedStage(directory); err != nil || f != nil {
			return f, pin, err
		}
	}
	f, err := os.CreateTemp(directory, ".compactfs-put-*")
	return f, nil, err
}

// ImportFile hard-links an immutable open file when both paths share a
// filesystem. Linux publishes directly from the descriptor; other systems
// validate a temporary pathname link against the fd before publication.
// Unsupported or unlinked sources fall back to streaming in the chunk store.
func (b *Local) ImportFile(ctx context.Context, key string, source *os.File, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := source.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != size {
		return errors.New("import source must be a regular file of the expected size")
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	directory, err := b.objectDirectory(name)
	if err != nil {
		return err
	}
	// A hard link can never cross filesystems. Probing the devices first avoids
	// syncing a staging file that can only be re-read and synced again inside
	// the destination store by the streaming fallback.
	if !importCanLink(info, directory) {
		return fmt.Errorf("%w: import source is on a different filesystem", ErrNotSupported)
	}
	if err := source.Sync(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if handled, linkErr := linkOpenFile(source, name); handled {
		if linkErr != nil && !errors.Is(linkErr, os.ErrExist) {
			return linkErr
		}
		if err := b.syncDirectory(directory); err != nil {
			return err
		}
		if linkErr != nil {
			return ErrExists
		}
		return nil
	}
	tmp, err := os.CreateTemp(directory, ".compactfs-import-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	defer os.Remove(tmpName)
	if err := os.Remove(tmpName); err != nil {
		return err
	}
	if err := os.Link(source.Name(), tmpName); err != nil {
		if unsupportedLink(err) || errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %v", ErrNotSupported, err)
		}
		return err
	}
	linked, err := os.Lstat(tmpName)
	if err != nil {
		return err
	}
	if !os.SameFile(info, linked) {
		return fmt.Errorf("%w: import source pathname changed", ErrNotSupported)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Link rather than rename avoids replacing an existing compressed object
	// if another writer won the content-addressed publication race.
	if err := os.Link(tmpName, name); errors.Is(err, os.ErrExist) {
		if err := b.syncDirectory(directory); err != nil {
			return err
		}
		return ErrExists
	} else if err != nil {
		return err
	}
	if err := os.Remove(tmpName); err != nil {
		return err
	}
	return b.syncDirectory(directory)
}

func (b *Local) syncDirectory(directory string) error {
	value, _ := b.directorySyncs.LoadOrStore(directory, &directorySync{})
	d := value.(*directorySync)
	return d.sync(func() error { return utils.SyncDir(directory) })
}

func unsupportedLink(err error) bool {
	return errors.Is(err, syscall.EXDEV) || errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EMLINK)
}

func (b *Local) objectDirectory(name string) (string, error) {
	directory := filepath.Dir(name)
	if _, durable := b.directories.Load(directory); durable {
		return directory, nil
	}
	return b.createObjectDirectory(directory)
}

// createObjectDirectory mkdirs and syncs the ancestor chain, then caches the
// leaf. The cache records durable ancestor publications, not liveness: an
// operator can replace a member device (or remove the tree) underneath a live
// process. Callers that observe ENOENT after a cached hit must drop the entry
// and retry once through recreateObjectDirectory.
func (b *Local) createObjectDirectory(directory string) (string, error) {
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return "", fmt.Errorf("create object directory: %w", err)
	}
	if err := b.confirmObjectDirectory(directory); err != nil {
		return "", err
	}
	return directory, nil
}

// 另一个写入者可能刚创建分片目录。只有完整的父链屏障成功后才缓存本目录。
// 文件导入和成员锁继续在创建入口同步。普通写在临时文件落盘之后、发布之前同步。
func (b *Local) confirmObjectDirectory(directory string) error {
	for current := directory; ; current = filepath.Dir(current) {
		if err := utils.SyncDir(current); err != nil {
			return err
		}
		if current == filepath.Clean(b.Root) || current == filepath.Dir(current) {
			break
		}
	}
	b.directories.Store(directory, struct{}{})
	return nil
}

func (b *Local) recreateObjectDirectory(directory string) (string, error) {
	b.directories.Delete(directory)
	return b.createObjectDirectory(directory)
}

func (b *Local) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return b.OpenFile(ctx, key)
}

func (b *Local) OpenFile(ctx context.Context, key string) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name, err := b.filename(key)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("open object %q: %w", key, err)
	}
	return f, nil
}

func (b *Local) Stat(ctx context.Context, key string) (Object, error) {
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	name, err := b.filename(key)
	if err != nil {
		return Object{}, err
	}
	info, err := os.Stat(name)
	if errors.Is(err, os.ErrNotExist) {
		return Object{}, ErrNotFound
	}
	if err != nil {
		return Object{}, fmt.Errorf("stat object %q: %w", key, err)
	}
	return Object{Key: key, Size: info.Size(), ModTime: info.ModTime()}, nil
}

func (b *Local) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := b.filename(key)
	if err != nil {
		return err
	}
	if err := os.Remove(name); errors.Is(err, os.ErrNotExist) {
		return ErrNotFound
	} else if err != nil {
		return fmt.Errorf("delete object %q: %w", key, err)
	}
	return nil
}

func (b *Local) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateObjectPrefix(prefix); err != nil {
		return nil, err
	}
	root := b.Root
	if slash := strings.LastIndexByte(prefix, '/'); slash >= 0 {
		root = filepath.Join(root, filepath.FromSlash(prefix[:slash]))
	}
	objects := make([]Object, 0)
	err := filepath.WalkDir(root, func(name string, entry os.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && name == root {
				return nil
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		// Staging files are not committed objects. List must hide them so
		// concurrent writers cannot make a namespace look foreign or make
		// inventories include partially written payloads.
		stagingName := entry.Name()
		if strings.HasPrefix(stagingName, ".compactfs-put-") || strings.HasPrefix(stagingName, ".compactfs-import-") {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		key, err := filepath.Rel(b.Root, name)
		if err != nil {
			return err
		}
		key = filepath.ToSlash(key)
		if strings.HasPrefix(key, prefix) {
			objects = append(objects, Object{Key: key, Size: info.Size(), ModTime: info.ModTime()})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return objects, nil
}

func (b *Local) filename(key string) (string, error) {
	clean, err := cleanKey(key)
	if err != nil {
		return "", err
	}
	return filepath.Join(b.Root, filepath.FromSlash(clean)), nil
}

var _ Backend = (*Local)(nil)
