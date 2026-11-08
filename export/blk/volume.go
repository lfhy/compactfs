// The volume adapter exposes persistent sparse volumes backed by the same chunk,
// compression, cache and writeback engine as compactfs files.
package blk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"syscall"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

const (
	SectorSize  = 512
	DefaultSize = int64(100 << 30)
)

// VolumeConfig contains block-specific settings. Shared storage options
// (chunking, caches, quota and backups) are configured with fs/option in core.New.
type VolumeConfig struct {
	FileSystem core.Access
	Name       string
	// Size is fixed at creation. Zero reopens the stored size, or creates a
	// DefaultSize volume when it does not exist. Existing sizes never change.
	Size     int64
	ReadOnly bool
	// SyncBackend makes FLUSH/FUA wait for backend persistence. Otherwise the
	// durable local raw cache is sufficient, as for mount --sync-mode=local.
	// A shared option.WithSyncBackend(true) also requires backend persistence.
	SyncBackend bool
}

type Volume struct {
	file        core.DataFile
	name        string
	size        int64
	readOnly    bool
	syncBackend bool
}

// Open must be called once per exported volume; all connections share its File.
func Open(ctx context.Context, cfg VolumeConfig) (*Volume, error) {
	if cfg.FileSystem == nil {
		return nil, errors.New("block volume requires a filesystem")
	}
	if cfg.Name == "" || cfg.Name == "." || cfg.Name == ".." || len(cfg.Name) > 255 || strings.ContainsAny(cfg.Name, "/\x00") {
		return nil, errors.New("invalid block volume name")
	}
	if cfg.Size < 0 || cfg.Size%SectorSize != 0 || cfg.Size > math.MaxInt64-int64(cfg.FileSystem.ChunkSize()) {
		return nil, errors.New("block size must be a positive multiple of 512, or zero for automatic size")
	}
	cs := cfg.FileSystem.ChunkSize()
	if cs < SectorSize || cs%SectorSize != 0 || uint64(cs) > math.MaxUint32 {
		return nil, errors.New("block chunk size must be a multiple of 512 and fit uint32")
	}
	dir, err := cfg.FileSystem.Lookup(ctx, 1, ".blk")
	if errors.Is(err, meta.ErrNotFound) && !cfg.ReadOnly {
		dir, err = cfg.FileSystem.Create(ctx, 1, ".blk", meta.KindDirectory, 0o700, 0, 0)
	}
	if err != nil {
		return nil, err
	}
	if dir.Kind != meta.KindDirectory {
		return nil, errors.New(".blk is not a directory")
	}
	entry, err := cfg.FileSystem.Lookup(ctx, dir.Inode, cfg.Name)
	var file core.DataFile
	if errors.Is(err, meta.ErrNotFound) && !cfg.ReadOnly {
		size := cfg.Size
		if size == 0 {
			size = DefaultSize
		}
		file, err = cfg.FileSystem.CreateData(ctx, dir.Inode, cfg.Name, size)
		if err == nil {
			entry, err = cfg.FileSystem.GetAttr(ctx, file.Inode())
		}
	}
	if err != nil {
		return nil, err
	}
	if entry.Kind != meta.KindFile || entry.Size <= 0 || entry.Size%SectorSize != 0 {
		return nil, errors.New("invalid stored block volume")
	}
	if cfg.Size != 0 && cfg.Size != entry.Size {
		return nil, fmt.Errorf("volume size is fixed at %d bytes; requested %d", entry.Size, cfg.Size)
	}
	if err := cfg.FileSystem.EnsureBlockGeometry(ctx, entry.Inode, entry.Size, cfg.ReadOnly); err != nil {
		return nil, err
	}
	if file == nil {
		file, err = cfg.FileSystem.OpenData(ctx, entry.Inode)
		if err != nil {
			return nil, err
		}
	}
	return &Volume{file: file, name: cfg.Name, size: entry.Size, readOnly: cfg.ReadOnly, syncBackend: cfg.SyncBackend}, nil
}

func (v *Volume) Name() string   { return v.name }
func (v *Volume) Size() int64    { return v.size }
func (v *Volume) ReadOnly() bool { return v.readOnly }

func (v *Volume) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if off < 0 || off > v.size {
		return 0, syscall.EINVAL
	}
	if int64(len(p)) > v.size-off {
		n, err := v.file.ReadAt(ctx, p[:v.size-off], off)
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	return v.file.ReadAt(ctx, p, off)
}

func (v *Volume) writable(off, length int64) error {
	if v.readOnly {
		return syscall.EROFS
	}
	if off < 0 || length < 0 || off > v.size || length > v.size-off {
		return syscall.EINVAL
	}
	return nil
}

func (v *Volume) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if err := v.writable(off, int64(len(p))); err != nil {
		return 0, err
	}
	return v.file.WriteAt(ctx, p, off)
}

func (v *Volume) Flush(ctx context.Context) error { return v.file.Sync(ctx, v.syncBackend) }

func (v *Volume) Trim(ctx context.Context, off, length int64) error {
	if err := v.writable(off, length); err != nil {
		return err
	}
	return v.file.Discard(ctx, off, length)
}

func (v *Volume) Zero(ctx context.Context, off, length int64, noHole bool) error {
	if err := v.writable(off, length); err != nil {
		return err
	}
	if !noHole {
		return v.Trim(ctx, off, length)
	}
	zero := make([]byte, 64<<10)
	for length > 0 {
		n := int64(len(zero))
		if n > length {
			n = length
		}
		if _, err := v.file.WriteAt(ctx, zero[:n], off); err != nil {
			return err
		}
		off, length = off+n, length-n
	}
	return nil
}

func (v *Volume) Close(ctx context.Context) error { return v.file.Close(ctx) }
