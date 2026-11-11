package meta

import (
	"context"
	"time"
)

// AttributeUpdate changes only inode permissions, ownership and modification
// time. A nil field preserves its current value; Mode contains permission and
// special bits only (0o7777), without file-type bits.
type AttributeUpdate struct {
	Mode    *uint32
	UID     *uint32
	GID     *uint32
	ModTime *time.Time
}

// UpdateAttributes updates the latest inode without copying or diffing its
// manifest. It preserves file data and namespace topology, and returns inode
// attributes with Chunks nil. As with other namespace mutations, asynchronous
// engines acknowledge queue acceptance; Sync establishes durability.
func (n *Namespace) UpdateAttributes(ctx context.Context, inode uint64, update AttributeUpdate) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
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
	n.snapshot.Entries[inode] = entry
	n.mu.Unlock()
	entry.Chunks = nil
	return entry, nil
}
