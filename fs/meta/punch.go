package meta

import (
	"context"
	"errors"

	"github.com/lfhy/compactfs/fs/chunk"
)

// ClearChunks atomically removes chunk mappings without changing file size.
// It returns retired references only after the metadata transaction commits.
// Content-addressed backend objects may still be shared by other files.
func (n *Namespace) ClearChunks(ctx context.Context, inode uint64, first, count int) ([]chunk.Ref, error) {
	if first < 0 || count < 0 || first > int(^uint(0)>>1)-count {
		return nil, errors.New("invalid chunk range")
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return nil, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return nil, ErrNotFound
	}
	if entry.Kind != KindFile {
		return nil, ErrNotDirectory
	}
	end := first + count
	if end > len(entry.Chunks) {
		end = len(entry.Chunks)
	}
	var retired []chunk.Ref
	for i := first; i < end; i++ {
		if entry.Chunks[i].Hash != "" {
			retired = append(retired, entry.Chunks[i])
		}
	}
	if len(retired) == 0 {
		return nil, nil
	}
	stamp := n.NewWriteStamp()
	entry.ModTime, entry.ChangeTime = stamp.ModTime, stamp.ChangeTime
	value, err := encodeEntryMetadata(entry)
	if err != nil {
		return nil, err
	}
	err = n.acceptPreparedLocked(func() error {
		return n.store.Engine.Update(ctx, func(tx Tx) error {
			if err := tx.Put([]byte(entriesBucket), inodeKey(inode), value); err != nil {
				return err
			}
			for i := first; i < end; i++ {
				if err := tx.Delete([]byte(chunksBucket), chunkKey(inode, uint64(i))); err != nil {
					return err
				}
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	clear(entry.Chunks[first:end])
	for len(entry.Chunks) > 0 && entry.Chunks[len(entry.Chunks)-1].Hash == "" {
		entry.Chunks = entry.Chunks[:len(entry.Chunks)-1]
	}
	n.publishEntryLocked(entry)
	n.acceptTimesLocked(inode, stamp, true, true)
	n.recordChangeLocked(true, Dentry{}, Dentry{}, inode)
	return retired, nil
}
