package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	DefaultDirectoryPageSize = 256
	MaxDirectoryPageSize     = 4096
)

// RangeReadTx can seek directly past an exclusive key within a bucket prefix.
// Keys and values are borrowed only for the duration of fn. A false result
// stops iteration without treating a full page as a storage error.
type RangeReadTx interface {
	Range(bucket, prefix, after []byte, fn func(key, value []byte) (bool, error)) error
}

// Barrier applies previously accepted updates without promising an fsync.
// Namespace holds its mutation lock while crossing this boundary for paging.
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

var errPageFull = errors.New("metadata directory page complete")

// ReadDirPage returns at most limit attributes ordered by name, strictly after
// cursor. Returned entries never contain chunk manifests. Use the last name as
// the next cursor; an empty page means EOF. Each page is consistent, but pages
// do not hold a long-lived database snapshot: concurrent changes may appear in
// later pages, and names inserted behind the cursor need a rewind to be seen.
func (n *Namespace) ReadDirPage(ctx context.Context, parent uint64, cursor string, limit int) ([]Entry, error) {
	entries, _, err := n.ReadDirPageSnapshot(ctx, parent, cursor, limit)
	return entries, err
}

// ReadDirPageSnapshot returns the same bounded page and its accepted Namespace
// RAM cursor under one lock. It preserves ReadDirPage's mutation lock and native
// index Barrier; neither is an fsync or a distributed quorum read barrier. Pages
// remain independent snapshots, not a single long-lived directory snapshot.
func (n *Namespace) ReadDirPageSnapshot(ctx context.Context, parent uint64, cursor string, limit int) ([]Entry, ChangeCursor, error) {
	if limit < 1 || limit > MaxDirectoryPageSize {
		return nil, ChangeCursor{}, fmt.Errorf("directory page size must be in 1..%d", MaxDirectoryPageSize)
	}
	if err := ctx.Err(); err != nil {
		return nil, ChangeCursor{}, err
	}
	// An accepted asynchronous create is already visible to Lookup. Bring the
	// persisted index to that same boundary before reading it; never fsync per
	// page and never leave a bbolt read transaction alive between calls.
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if barrier, ok := n.store.Engine.(Barrier); ok {
		if err := barrier.Barrier(ctx); err != nil {
			return nil, ChangeCursor{}, err
		}
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	observed := n.changeCursorLocked()
	directory, ok := n.snapshot.Entries[parent]
	if !ok {
		return nil, observed, ErrNotFound
	}
	if directory.Kind != KindDirectory {
		return nil, observed, ErrNotDirectory
	}
	prefix := inodeKey(parent)
	var after []byte
	if cursor != "" {
		after = dentryKey(parent, cursor)
	}
	entries := make([]Entry, 0, limit)
	err := n.store.Engine.View(ctx, func(tx ReadTx) error {
		visit := func(key, value []byte) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if len(value) != 8 || len(key) <= 8 {
				return false, errors.New("invalid metadata directory record")
			}
			entry, ok := n.snapshot.Entries[binary.BigEndian.Uint64(value)]
			name := string(key[8:])
			if !ok || n.children[parent][name] != entry.Inode {
				return false, errors.New("metadata directory index diverged from namespace")
			}
			entry.Parent, entry.Name = parent, name
			entry.Chunks = nil
			entry.Xattrs = nil
			entries = append(entries, entry)
			return len(entries) < limit, nil
		}
		if ordered, ok := tx.(RangeReadTx); ok {
			return ordered.Range([]byte(dentriesBucket), prefix, after, visit)
		}
		// Ephemeral/test engines may only implement sorted ForEach. The production
		// B+tree seeks to after directly, rather than scanning earlier pages.
		err := tx.ForEach([]byte(dentriesBucket), prefix, func(key, value []byte) error {
			if len(after) > 0 && bytes.Compare(key, after) <= 0 {
				return nil
			}
			more, err := visit(key, value)
			if err != nil {
				return err
			}
			if !more {
				return errPageFull
			}
			return nil
		})
		if errors.Is(err, errPageFull) {
			return nil
		}
		return err
	})
	if err != nil {
		return nil, observed, err
	}
	return entries, observed, nil
}
