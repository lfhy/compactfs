package meta

import (
	"context"
	"encoding/binary"
	"errors"
)

const orphansBucket = "orphans"

func readOrphans(tx ReadTx) (map[uint64]string, error) {
	var result map[uint64]string
	err := tx.ForEach([]byte(orphansBucket), nil, func(key, value []byte) error {
		if len(key) != 8 || len(value) == 0 {
			return errors.New("invalid orphan record")
		}
		if result == nil {
			result = make(map[uint64]string)
		}
		result[binary.BigEndian.Uint64(key)] = string(value)
		return nil
	})
	return result, err
}

// UnlinkRetained removes a name while retaining a last-link inode for its owner.
// The caller must serialize new opens and eventually call ReapOrphan.
func (n *Namespace) UnlinkRetained(ctx context.Context, parent uint64, name string, kind UnlinkKind) (Entry, error) {
	if err := kind.Validate(); err != nil {
		return Entry{}, err
	}
	if err := validateName(name); err != nil {
		return Entry{}, err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.unlinkLocked(ctx, parent, name, kind, true)
}

func (n *Namespace) UnlinkInodeRetained(ctx context.Context, inode uint64) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if inode == 1 {
		return Entry{}, ErrRootMutation
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok || n.snapshot.Orphans[inode] != "" {
		return Entry{}, ErrNotFound
	}
	return n.unlinkLocked(ctx, entry.Parent, entry.Name, UnlinkAny, true)
}

func (n *Namespace) RenameEntryRetained(ctx context.Context, parent uint64, name string, newParent uint64, newName string) (Entry, error) {
	if err := validateName(name); err != nil {
		return Entry{}, err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.renameEntryLocked(ctx, parent, name, newParent, newName, true, true)
}

func (n *Namespace) RenameReplaceRetained(ctx context.Context, inode, newParent uint64, newName string) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if inode == 1 {
		return Entry{}, ErrRootMutation
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok || n.snapshot.Orphans[inode] != "" {
		return Entry{}, ErrNotFound
	}
	return n.renameEntryLocked(ctx, entry.Parent, entry.Name, newParent, newName, true, true)
}

func (n *Namespace) IsOrphan(inode uint64) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.snapshot.Orphans[inode] != ""
}

// ReapOrphan removes only an already detached inode. Its former name may have
// been reused, so reaping never touches the dentry index.
func (n *Namespace) ReapOrphan(ctx context.Context, inode uint64) (Entry, error) {
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.snapshot.Orphans[inode] == "" {
		return Entry{}, nil
	}
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return Entry{}, ErrInvalidEntry
	}
	if err := n.acceptPreparedLocked(func() error {
		return n.store.applyTopology(ctx, nil, []Entry{entry}, func(tx Tx) error {
			return tx.Delete([]byte(orphansBucket), inodeKey(inode))
		})
	}); err != nil {
		return Entry{}, err
	}
	delete(n.snapshot.Entries, inode)
	delete(n.timeOrders, inode)
	delete(n.snapshot.Orphans, inode)
	delete(n.links, inode)
	delete(n.children, inode)
	n.recordChangeLocked(true, Dentry{}, Dentry{}, inode)
	entry.Nlink = 0
	return cloneEntry(entry), nil
}

// OrphanInodes returns only detached inode IDs, without copying live manifests.
func (n *Namespace) OrphanInodes() []uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ids := make([]uint64, 0, len(n.snapshot.Orphans))
	for inode := range n.snapshot.Orphans {
		ids = append(ids, inode)
	}
	return ids
}
