package meta

import (
	"context"
	"time"
)

// AttributeUpdate changes only inode permissions, ownership and access/modify
// times. Any nonempty request updates ctime, including setting the same value. A nil field preserves its current value; Mode contains permission and
// special bits only (0o7777), without file-type bits.
type AttributeUpdate struct {
	Mode       *uint32
	UID        *uint32
	GID        *uint32
	ModTime    *time.Time
	AccessTime *time.Time
}

// UpdateAttributes updates the latest inode without copying or diffing its
// manifest. It preserves file data and namespace topology, and returns inode
// attributes with Chunks nil. As with other namespace mutations, asynchronous
// engines acknowledge queue acceptance; Sync establishes durability.
func (n *Namespace) UpdateAttributes(ctx context.Context, inode uint64, update AttributeUpdate) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return Entry{}, err
	}
	n.mu.RLock()
	entry, ok := n.snapshot.Entries[inode]
	n.mu.RUnlock()
	if !ok {
		return Entry{}, ErrNotFound
	}
	if update.Mode != nil {
		entry.Mode = *update.Mode
	}
	if update.UID != nil {
		entry.UID = *update.UID
	}
	if update.GID != nil {
		entry.GID = *update.GID
	}
	changed := update.Mode != nil || update.UID != nil || update.GID != nil || update.ModTime != nil || update.AccessTime != nil
	stamp := WriteStamp{}
	if changed {
		stamp = n.NewWriteStamp()
		// 粗粒度系统时钟可能连续给出同一时刻。只在同一 inode 碰到相等的 ctime 时
		// 重新采样，使用请求内的真实 UTC，不能合成未来值或改变显式 mtime 和回放记录。
		for stamp.ChangeTime.Equal(entry.ChangeTime) {
			select {
			case <-ctx.Done():
				return Entry{}, ctx.Err()
			case <-time.After(time.Nanosecond):
				stamp.ChangeTime = time.Now().UTC()
			}
		}
		entry.ChangeTime = stamp.ChangeTime
	}
	if update.AccessTime != nil {
		entry.AccessTime = *update.AccessTime
	}
	if update.ModTime != nil {
		entry.ModTime = *update.ModTime
	}
	// Encode before queueing: an asynchronous callback must own immutable input
	// and remain safe to retry after this call or another mutation returns.
	value, err := encodeEntryMetadata(entry)
	if err != nil {
		return Entry{}, err
	}
	key := inodeKey(inode)
	if err := updateNamespace(ctx, n.store.Engine, func(tx Tx) error {
		return tx.Put([]byte(entriesBucket), key, value)
	}); err != nil {
		return Entry{}, err
	}
	// mutationMu keeps the prepared inode current while the engine accepts the
	// transaction. Readers may continue using the previous image during queue
	// backpressure or synchronous storage I/O.
	n.mu.Lock()
	n.publishEntryLocked(entry)
	if changed {
		n.acceptTimesLocked(inode, stamp, update.ModTime != nil, true)
		n.recordChangeLocked(false, Dentry{}, Dentry{}, inode)
	}
	n.mu.Unlock()
	entry.Chunks = nil
	entry.Xattrs = nil
	return entry, nil
}
