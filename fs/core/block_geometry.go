package core

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/fs/meta"
)

const blockGeometryBucket = "compactfs.block.v1"

// EnsureBlockGeometry validates a block volume's immutable geometry against
// the authoritative namespace. Only a writable file without chunks may obtain
// a first record. A restored volume inherits its original inode's geometry.
func (f *FileSystem) EnsureBlockGeometry(ctx context.Context, inode uint64, size int64, readOnly bool) error {
	entry, err := f.namespace.Get(inode)
	if err != nil {
		return err
	}
	if entry.Kind != meta.KindFile || size <= 0 || size%512 != 0 || entry.Size != size {
		return errors.New("invalid stored block volume")
	}
	cs := f.ChunkSize()
	if cs < 512 || cs%512 != 0 || uint64(cs) > uint64(^uint32(0)) {
		return errors.New("block chunk size must be a multiple of 512 and fit uint32")
	}
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, inode)
	geometry := make([]byte, 20)
	copy(geometry, "CBV1")
	binary.BigEndian.PutUint64(geometry[4:], uint64(size))
	binary.BigEndian.PutUint32(geometry[12:], uint32(cs))
	binary.BigEndian.PutUint32(geometry[16:], 512)
	engine := f.namespace.Store().Engine
	check := func(recordKey []byte, message string) error {
		return engine.View(ctx, func(tx meta.ReadTx) error {
			stored, err := tx.Get([]byte(blockGeometryBucket), recordKey)
			if err != nil {
				return err
			}
			if string(stored) != string(geometry) {
				return errors.New(message)
			}
			return nil
		})
	}
	err = check(key, "stored block geometry differs: restore the original chunk size and volume size")
	if errors.Is(err, meta.ErrNotFound) {
		origin, e := f.namespace.Store().RestoreOrigin(ctx, inode)
		if e != nil {
			return e
		}
		if origin != inode {
			originKey := make([]byte, 8)
			binary.BigEndian.PutUint64(originKey, origin)
			err = check(originKey, "restored block geometry differs from original volume")
		}
	}
	if errors.Is(err, meta.ErrNotFound) && !readOnly && len(entry.Chunks) == 0 {
		err = engine.Update(ctx, func(tx meta.Tx) error { return tx.Put([]byte(blockGeometryBucket), key, geometry) })
	}
	if err != nil {
		return fmt.Errorf("block geometry: %w", err)
	}
	return f.SyncMetadata(ctx)
}
