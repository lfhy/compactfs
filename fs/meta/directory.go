package meta

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
)

func (n *Namespace) directoryEntriesAfterLocked(ctx context.Context, parent uint64, cursor string, limit, capacity int, reuse []Entry) ([]Entry, error) {
	entries := reuse
	var stack [128]*directoryNode
	depth := 0
	node := n.directoryIndex[parent]
	for node != nil || depth != 0 {
		for node != nil {
			if node.name > cursor {
				stack[depth] = node
				depth++
				node = node.left
				continue
			}
			node = node.right
		}
		if depth == 0 {
			break
		}
		depth--
		node = stack[depth]
		stack[depth] = nil
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// directoryIndex is published together with children under n.mu.  The
		// index node already carries the authoritative dentry inode, so avoid a
		// second name lookup in children on every paged entry.  Mutation paths
		// update both structures while holding the same lock; a published index
		// node therefore cannot observe a different child in this read section.
		inode := node.inode
		if entries == nil {
			entries = make([]Entry, 0, capacity)
		}
		if len(entries) == cap(entries) {
			entries = append(entries, Entry{})
		} else {
			entries = entries[:len(entries)+1]
		}
		dst := &entries[len(entries)-1]
		if node.attr != nil {
			dst.copyDirectoryView(node.attr, parent, node.name)
		} else if entry, ok := n.snapshot.Entries[inode]; ok {
			dst.copyDirectoryView(&entry, parent, node.name)
		} else {
			return nil, errors.New("metadata directory index diverged from namespace")
		}
		if len(entries) == limit {
			return entries, nil
		}
		node = node.right
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

// copyDirectoryView copies only fields needed by bounded directory pages.
// Chunk manifests and xattrs are intentionally omitted, so avoid copying their
// slice/map headers on every entry while preserving the bounded inode fields
// consumed by local exporters.
func (dst *Entry) copyDirectoryView(src *Entry, parent uint64, name string) {
	dst.Inode = src.Inode
	dst.Parent = parent
	dst.Name = name
	dst.SymlinkTarget = src.SymlinkTarget
	dst.Kind = src.Kind
	dst.Rdev = src.Rdev
	dst.Nlink = src.Nlink
	dst.Mode = src.Mode
	dst.UID = src.UID
	dst.GID = src.GID
	dst.Size = src.Size
	dst.ModTime = src.ModTime
	dst.AccessTime = src.AccessTime
	dst.ChangeTime = src.ChangeTime
	dst.Chunks = nil
	dst.Xattrs = nil
}

const (
	DefaultDirectoryPageSize = 256
	MaxDirectoryPageSize     = 4096
)

// DirectoryItem is the compact, immutable part of a directory entry. Name is
// an opaque byte string. Inode attributes must be obtained separately when a
// protocol needs more than directory names and file types.
type DirectoryItem struct {
	Inode uint64
	Name  string
	Kind  Kind
}

// DirectoryEntryCount returns a current directory size hint without
// materializing entries. It is not a snapshot and must not replace paged
// traversal.
func (n *Namespace) DirectoryEntryCount(ctx context.Context, parent uint64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, ok := n.snapshot.Entries[parent]
	if !ok {
		return 0, ErrNotFound
	}
	if entry.Kind != KindDirectory {
		return 0, ErrNotDirectory
	}
	return len(n.children[parent]), nil
}

// RangeReadTx can seek directly past an exclusive key within a bucket prefix.
// Keys and values are borrowed only for the duration of fn. A false result
// stops iteration without treating a full page as a storage error.
type RangeReadTx interface {
	Range(bucket, prefix, after []byte, fn func(key, value []byte) (bool, error)) error
}

// Barrier applies previously accepted updates without promising an fsync.
type Barrier interface{ Barrier(context.Context) error }

func dentryKey(parent uint64, name string) []byte {
	key := make([]byte, 8+len(name))
	binary.BigEndian.PutUint64(key, parent)
	copy(key[8:], name)
	return key
}

func deleteDentry(tx Tx, inode []byte) error {
	value, err := tx.Get([]byte(entriesBucket), inode)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	entry, err := decodeEntry(value)
	if err != nil {
		return err
	}
	if entry.Inode == 1 {
		return nil
	}
	return tx.Delete([]byte(dentriesBucket), dentryKey(entry.Parent, entry.Name))
}

func replaceDentry(tx Tx, entry Entry) error {
	if entry.Inode == 1 {
		return nil
	}
	value, err := tx.Get([]byte(entriesBucket), inodeKey(entry.Inode))
	if err == nil {
		old, err := decodeEntry(value)
		if err != nil {
			return err
		}
		if old.Parent == entry.Parent && old.Name == entry.Name {
			return nil
		}
		if err := tx.Delete([]byte(dentriesBucket), dentryKey(old.Parent, old.Name)); err != nil {
			return err
		}
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}
	return tx.Put([]byte(dentriesBucket), dentryKey(entry.Parent, entry.Name), inodeKey(entry.Inode))
}

func readDentries(tx ReadTx) ([]Dentry, error) {
	result := make([]Dentry, 0)
	err := tx.ForEach([]byte(dentriesBucket), nil, func(key, value []byte) error {
		if len(key) <= 8 || len(value) != 8 {
			return errors.New("invalid metadata dentry record")
		}
		result = append(result, Dentry{Parent: binary.BigEndian.Uint64(key), Name: string(key[8:]), Inode: binary.BigEndian.Uint64(value)})
		return nil
	})
	return result, err
}

// ReadDirPage returns at most limit attributes ordered by name, strictly after
// cursor. Returned entries never contain chunk manifests. Use the last name as
// the next cursor; an empty page means EOF. Each page is consistent, but pages
// do not hold a long-lived directory snapshot: concurrent changes may appear in
// later pages, and names inserted behind the cursor need a rewind to be seen.
func (n *Namespace) ReadDirPage(ctx context.Context, parent uint64, cursor string, limit int) ([]Entry, error) {
	entries, _, err := n.ReadDirPageSnapshot(ctx, parent, cursor, limit)
	return entries, err
}

// ReadDirPageSnapshot returns the same bounded page and its accepted Namespace
// RAM cursor under one short read lock. It reads the Namespace's ordered RAM
// index without waiting for engine admission, a Barrier or persistence. This is
// not a distributed quorum read barrier. Pages remain independent snapshots.
func (n *Namespace) ReadDirPageSnapshot(ctx context.Context, parent uint64, cursor string, limit int) ([]Entry, ChangeCursor, error) {
	if limit < 1 || limit > MaxDirectoryPageSize {
		return nil, ChangeCursor{}, fmt.Errorf("directory page size must be in 1..%d", MaxDirectoryPageSize)
	}
	if err := ctx.Err(); err != nil {
		return nil, ChangeCursor{}, err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	observed := n.changeCursorLocked()
	if err := ctx.Err(); err != nil {
		return nil, observed, err
	}
	directory, ok := n.snapshot.Entries[parent]
	if !ok {
		return nil, observed, ErrNotFound
	}
	if directory.Kind != KindDirectory {
		return nil, observed, ErrNotDirectory
	}
	entries, err := n.directoryEntriesAfterLocked(ctx, parent, cursor, limit, min(limit, len(n.children[parent])), nil)
	if err != nil {
		return nil, observed, err
	}
	return entries, observed, nil
}

// ReadDirPageInto is the bounded attribute page with caller-owned reuse. The
// caller must not retain or mutate the returned backing array after the next
// call using the same buffer. It has the same cursor, lock, and visibility
// semantics as ReadDirPage; the buffer only removes per-page slice allocation.
func (n *Namespace) ReadDirPageInto(ctx context.Context, parent uint64, cursor string, limit int, reuse []Entry) ([]Entry, error) {
	if limit < 1 || limit > MaxDirectoryPageSize {
		return nil, fmt.Errorf("directory page size must be in 1..%d", MaxDirectoryPageSize)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	directory, ok := n.snapshot.Entries[parent]
	if !ok {
		return nil, ErrNotFound
	}
	if directory.Kind != KindDirectory {
		return nil, ErrNotDirectory
	}
	if cap(reuse) > limit {
		reuse = reuse[:limit]
	}
	entries, err := n.directoryEntriesAfterLocked(ctx, parent, cursor, limit, min(limit, len(n.children[parent])), reuse[:0])
	if err != nil {
		return nil, err
	}
	if len(entries) <= cap(reuse) {
		full := reuse[:cap(reuse)]
		clear(full[len(entries):])
	}
	return entries, nil
}

// ReadDirNames returns at most limit compact entries strictly after cursor in
// raw-byte name order. It shares ReadDirPage's accepted RAM visibility and
// independent page/rewind semantics, without copying mutable inode attributes
// or waiting for the engine. An empty page means EOF.
func (n *Namespace) ReadDirNames(ctx context.Context, parent uint64, cursor string, limit int) ([]DirectoryItem, error) {
	if limit < 1 || limit > MaxDirectoryPageSize {
		return nil, fmt.Errorf("directory page size must be in 1..%d", MaxDirectoryPageSize)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	directory, ok := n.snapshot.Entries[parent]
	if !ok {
		return nil, ErrNotFound
	}
	if directory.Kind != KindDirectory {
		return nil, ErrNotDirectory
	}
	entries, err := directoryNamesAfter(ctx, n.directoryIndex[parent], cursor, limit, min(limit, len(n.children[parent])))
	if err != nil {
		return nil, err
	}
	return entries, nil
}
