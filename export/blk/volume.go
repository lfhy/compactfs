// The volume adapter exposes persistent sparse volumes backed by the same chunk,
// compression, cache and writeback engine as compactfs files.
package blk

import (
	"context"
	"encoding/binary"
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
	SectorSize     = 512
	DefaultSize    = int64(100 << 30)
	geometryBucket = "compactfs.block.v1"
)

// VolumeConfig contains block-specific settings. Shared storage options
// (chunking, caches, quota and backups) are configured with fs/option in core.New.
type VolumeConfig struct {
	FileSystem *core.FileSystem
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
	file        *core.File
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
	namespace := cfg.FileSystem.Namespace()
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
	dir, err := namespace.Lookup(1, ".blk")
	if errors.Is(err, meta.ErrNotFound) && !cfg.ReadOnly {
		dir, err = namespace.Create(ctx, 1, ".blk", meta.KindDirectory, 0o700, 0, 0)
	}
	if err != nil {
		return nil, err
	}
	if dir.Kind != meta.KindDirectory {
		return nil, errors.New(".blk is not a directory")
	}
	entry, err := namespace.Lookup(dir.Inode, cfg.Name)
	var file *core.File
	if errors.Is(err, meta.ErrNotFound) && !cfg.ReadOnly {
		size := cfg.Size
		if size == 0 {
			size = DefaultSize
		}
		file, err = cfg.FileSystem.CreateFile(ctx, dir.Inode, cfg.Name, size)
		if err == nil {
			entry, err = namespace.Get(file.Inode())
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
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, entry.Inode)
	geometry := make([]byte, 20)
	copy(geometry, "CBV1")
	binary.BigEndian.PutUint64(geometry[4:], uint64(entry.Size))
	binary.BigEndian.PutUint32(geometry[12:], uint32(cs))
	binary.BigEndian.PutUint32(geometry[16:], SectorSize)
	engine := namespace.Store().Engine
	err = engine.View(ctx, func(tx meta.ReadTx) error {
		stored, err := tx.Get([]byte(geometryBucket), key)
		if err != nil {
			return err
		}
		if string(stored) != string(geometry) {
			return errors.New("stored block geometry differs: restore the original chunk size and volume size")
		}
		return nil
	})
	if errors.Is(err, meta.ErrNotFound) {
		// History restoration intentionally allocates a fresh inode. Geometry
		// remains immutable and belongs to the original volume identity.
		origin, e := namespace.Store().RestoreOrigin(ctx, entry.Inode)
		if e != nil {
			return nil, e
		}
		if origin != entry.Inode {
			originKey := make([]byte, 8)
			binary.BigEndian.PutUint64(originKey, origin)
			err = engine.View(ctx, func(tx meta.ReadTx) error {
				stored, e := tx.Get([]byte(geometryBucket), originKey)
				if e != nil {
					return e
				}
				if string(stored) != string(geometry) {
					return errors.New("restored block geometry differs from original volume")
				}
				return nil
			})
		}
	}
	if errors.Is(err, meta.ErrNotFound) && !cfg.ReadOnly && len(entry.Chunks) == 0 {
		err = engine.Update(ctx, func(tx meta.Tx) error { return tx.Put([]byte(geometryBucket), key, geometry) })
	}
	if err != nil {
		return nil, fmt.Errorf("block geometry: %w", err)
	}
	if s, ok := engine.(meta.Syncer); ok {
		if err := s.Sync(ctx); err != nil {
			return nil, err
		}
	}
	if file == nil {
		file, err = cfg.FileSystem.OpenFile(ctx, dir.Inode, cfg.Name)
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
