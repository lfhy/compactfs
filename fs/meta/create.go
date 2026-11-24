package meta

import (
	"context"
	"encoding/binary"
)

// applyCreate persists a new inode with its initial attributes and the
// parent's updated attributes. Namespace already checked the name and reserved
// the inode under its locks; neither entry needs an existing-dentry lookup or
// a chunk-manifest diff.
func (s *EngineStore) applyCreate(ctx context.Context, entry, parent Entry) error {
	value, err := encodeEntryMetadata(entry)
	if err != nil {
		return err
	}
	parentValue, err := encodeEntryMetadata(parent)
	if err != nil {
		return err
	}
	// The callback owns these immutable keys and encoded values until the
	// asynchronous engine commits them. Reuse the inode key as the dentry value.
	keys := make([]byte, 24+len(entry.Name))
	inodeKey, parentKey, nameKey := keys[:8], keys[8:16], keys[16:]
	binary.BigEndian.PutUint64(inodeKey, entry.Inode)
	binary.BigEndian.PutUint64(parentKey, parent.Inode)
	binary.BigEndian.PutUint64(nameKey, entry.Parent)
	copy(nameKey[8:], entry.Name)
	next := entry.Inode + 1
	return updateNamespace(ctx, s.Engine, func(tx Tx) error {
		if err := tx.Put([]byte(dentriesBucket), nameKey, inodeKey); err != nil {
			return err
		}
		if err := tx.Put([]byte(entriesBucket), inodeKey, value); err != nil {
			return err
		}
		if err := tx.Put([]byte(entriesBucket), parentKey, parentValue); err != nil {
			return err
		}
		// Different parents can reach queue admission out of inode order.
		// Preserve the allocator's durable high-water mark on every retry.
		return putNextInode(tx, next)
	})
}
