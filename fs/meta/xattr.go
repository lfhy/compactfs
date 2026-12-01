package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sort"
	"strings"
	"syscall"
)

const xattrsBucket = "xattrs"

const (
	XattrCreate        uint32 = 1
	XattrReplace       uint32 = 2
	MaxXattrNameBytes         = 255
	MaxXattrValueBytes        = 65536
	MaxXattrListBytes         = 65536
	MaxXattrCount             = 4096
	// Values and names are separately bounded: at most 1 MiB of values and
	// MaxXattrCount names of MaxXattrNameBytes each may belong to one inode.
	MaxXattrTotalValueBytes = 1 << 20
)

func validateXattrName(name string) error {
	if name == "" || strings.IndexByte(name, 0) >= 0 {
		return syscall.EINVAL
	}
	if len(name) > MaxXattrNameBytes {
		return syscall.ERANGE
	}
	return nil
}

func validateXattrs(attrs map[string][]byte) error {
	if len(attrs) > MaxXattrCount {
		return syscall.ENOSPC
	}
	total := 0
	for name, value := range attrs {
		if err := validateXattrName(name); err != nil {
			return err
		}
		if len(value) > MaxXattrValueBytes {
			return syscall.E2BIG
		}
		total += len(value)
		if total > MaxXattrTotalValueBytes {
			return syscall.ENOSPC
		}
	}
	return nil
}

func cloneXattrs(attrs map[string][]byte) map[string][]byte {
	if len(attrs) == 0 {
		return nil
	}
	result := make(map[string][]byte, len(attrs))
	for name, value := range attrs {
		result[name] = append([]byte{}, value...)
	}
	return result
}

func sortedXattrNames(attrs map[string][]byte) []string {
	names := make([]string, 0, len(attrs))
	for name := range attrs {
		names = append(names, name)
	}
	sort.Strings(names) // Go compares raw string bytes; names need not be UTF-8.
	return names
}

func xattrKey(inode uint64, name string) []byte {
	key := make([]byte, 8+len(name))
	binary.BigEndian.PutUint64(key, inode)
	copy(key[8:], name)
	return key
}

func readXattrs(tx ReadTx, entries map[uint64]Entry) error {
	totals := make(map[uint64]int)
	return tx.ForEach([]byte(xattrsBucket), nil, func(key, value []byte) error {
		if len(key) <= 8 {
			return errors.New("invalid metadata xattr key")
		}
		inode, name := binary.BigEndian.Uint64(key), string(key[8:])
		entry, ok := entries[inode]
		if !ok {
			return errors.New("metadata xattr references unknown inode")
		}
		if err := validateXattrName(name); err != nil {
			return err
		}
		if len(value) > MaxXattrValueBytes {
			return syscall.E2BIG
		}
		if len(entry.Xattrs) >= MaxXattrCount {
			return syscall.ENOSPC
		}
		totals[inode] += len(value)
		if totals[inode] > MaxXattrTotalValueBytes {
			return syscall.ENOSPC
		}
		if entry.Xattrs == nil {
			entry.Xattrs = make(map[string][]byte)
		}
		if _, exists := entry.Xattrs[name]; exists {
			return errors.New("duplicate metadata xattr")
		}
		entry.Xattrs[name] = append([]byte{}, value...)
		entries[inode] = entry
		return nil
	})
}

func putXattrs(tx Tx, inode uint64, attrs map[string][]byte) error {
	for _, name := range sortedXattrNames(attrs) {
		if err := tx.Put([]byte(xattrsBucket), xattrKey(inode, name), attrs[name]); err != nil {
			return err
		}
	}
	return nil
}

func deleteXattrs(tx Tx, inode uint64) error {
	var keys [][]byte
	if err := tx.ForEach([]byte(xattrsBucket), inodeKey(inode), func(key, _ []byte) error {
		keys = append(keys, bytes.Clone(key))
		return nil
	}); err != nil {
		return err
	}
	for _, key := range keys {
		if err := tx.Delete([]byte(xattrsBucket), key); err != nil {
			return err
		}
	}
	return nil
}

func clearXattrs(tx Tx) error {
	var keys [][]byte
	if err := tx.ForEach([]byte(xattrsBucket), nil, func(key, _ []byte) error {
		keys = append(keys, bytes.Clone(key))
		return nil
	}); err != nil {
		return err
	}
	for _, key := range keys {
		if err := tx.Delete([]byte(xattrsBucket), key); err != nil {
			return err
		}
	}
	return nil
}

// GetXattr returns caller-owned bytes. A present empty value is distinct from
// ENODATA; inode absence remains ErrNotFound. No manifest is read or copied.
func (n *Namespace) GetXattr(ctx context.Context, inode uint64, name string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateXattrName(name); err != nil {
		return nil, err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return nil, ErrNotFound
	}
	value, exists := entry.Xattrs[name]
	if !exists {
		return nil, syscall.ENODATA
	}
	return bytes.Clone(value), nil
}

// ListXattr returns a byte-sorted, NUL-delimited name list. The list may exceed
// Linux's response limit even when individual attributes fit storage limits.
func (n *Namespace) ListXattr(ctx context.Context, inode uint64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return nil, ErrNotFound
	}
	size := 0
	for name := range entry.Xattrs {
		size += len(name) + 1
	}
	if size > MaxXattrListBytes {
		return nil, syscall.E2BIG
	}
	result := make([]byte, 0, size)
	for _, name := range sortedXattrNames(entry.Xattrs) {
		result = append(result, name...)
		result = append(result, 0)
	}
	return result, nil
}

func checkSetXattr(entry Entry, name string, value []byte, flags uint32) error {
	if err := validateXattrName(name); err != nil {
		return err
	}
	if flags != 0 && flags != XattrCreate && flags != XattrReplace {
		return syscall.EINVAL
	}
	if len(value) > MaxXattrValueBytes {
		return syscall.E2BIG
	}
	old, exists := entry.Xattrs[name]
	if flags == XattrCreate && exists {
		return syscall.EEXIST
	}
	if flags == XattrReplace && !exists {
		return syscall.ENODATA
	}
	if !exists && len(entry.Xattrs) >= MaxXattrCount {
		return syscall.ENOSPC
	}
	total := len(value) - len(old)
	for _, v := range entry.Xattrs {
		total += len(v)
	}
	if total > MaxXattrTotalValueBytes {
		return syscall.ENOSPC
	}
	return nil
}

// CheckSetXattr performs the same validation as SetXattr without publishing,
// allocating a timestamp or touching the engine. The mutation rechecks it.
func (n *Namespace) CheckSetXattr(ctx context.Context, inode uint64, name string, value []byte, flags uint32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return ErrNotFound
	}
	return checkSetXattr(entry, name, value, flags)
}

func (n *Namespace) CheckRemoveXattr(ctx context.Context, inode uint64, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateXattrName(name); err != nil {
		return err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	entry, ok := n.snapshot.Entries[inode]
	if !ok {
		return ErrNotFound
	}
	if _, exists := entry.Xattrs[name]; !exists {
		return syscall.ENODATA
	}
	return nil
}

// SetXattr atomically stores one value and ctime. Namespace strings and byte
// slices are immutable after publication; only the new value is copied here.
func (n *Namespace) SetXattr(ctx context.Context, inode uint64, name string, value []byte, flags uint32) error {
	return n.mutateXattr(ctx, inode, name, value, flags, false)
}

func (n *Namespace) RemoveXattr(ctx context.Context, inode uint64, name string) error {
	return n.mutateXattr(ctx, inode, name, nil, 0, true)
}

func (n *Namespace) mutateXattr(ctx context.Context, inode uint64, name string, value []byte, flags uint32, remove bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n.mutationMu.Lock()
	defer n.mutationMu.Unlock()
	if err := n.recoveryErrLocked(); err != nil {
		return err
	}
	n.mu.RLock()
	entry, ok := n.snapshot.Entries[inode]
	n.mu.RUnlock()
	if !ok {
		return ErrNotFound
	}
	if remove {
		if err := validateXattrName(name); err != nil {
			return err
		}
		if _, exists := entry.Xattrs[name]; !exists {
			return syscall.ENODATA
		}
	} else if err := checkSetXattr(entry, name, value, flags); err != nil {
		return err
	}
	attrs := make(map[string][]byte, len(entry.Xattrs)+1)
	for oldName, oldValue := range entry.Xattrs {
		attrs[oldName] = oldValue
	}
	if remove {
		delete(attrs, name)
	} else {
		attrs[name] = append([]byte{}, value...)
	}
	if len(attrs) == 0 {
		attrs = nil
	}
	entry.Xattrs = attrs
	stamp := n.NewWriteStamp()
	entry.ChangeTime = stamp.ChangeTime
	encoded, err := encodeEntryMetadata(entry)
	if err != nil {
		return err
	}
	key := xattrKey(inode, name)
	if err := updateNamespace(ctx, n.store.Engine, func(tx Tx) error {
		if err := tx.Put([]byte(entriesBucket), inodeKey(inode), encoded); err != nil {
			return err
		}
		if remove {
			return tx.Delete([]byte(xattrsBucket), key)
		}
		return tx.Put([]byte(xattrsBucket), key, attrs[name])
	}); err != nil {
		return err
	}
	n.mu.Lock()
	n.publishEntryLocked(entry)
	n.acceptTimesLocked(inode, stamp, false, true)
	n.recordChangeLocked(false, Dentry{}, Dentry{}, inode)
	n.mu.Unlock()
	return nil
}

// RestoreAttributes restores a complete historical attribute image, including
// xattrs, while preserving the current inode identity, names and file data.
// Ordinary Update/Modify deliberately cannot replace current xattrs.
func (n *Namespace) RestoreAttributes(ctx context.Context, inode uint64, source Entry) (Entry, error) {
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	if err := validateXattrs(source.Xattrs); err != nil {
		return Entry{}, err
	}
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
	entry.Mode, entry.UID, entry.GID = source.Mode, source.UID, source.GID
	entry.AccessTime, entry.ModTime = source.AccessTime, source.ModTime
	entry.Xattrs = cloneXattrs(source.Xattrs)
	stamp := n.NewWriteStamp()
	entry.ChangeTime = stamp.ChangeTime
	attrs := entry.Xattrs // immutable callback input survives stripping returned attrs
	encoded, err := encodeEntryMetadata(entry)
	if err != nil {
		return Entry{}, err
	}
	if err := updateNamespace(ctx, n.store.Engine, func(tx Tx) error {
		if err := tx.Put([]byte(entriesBucket), inodeKey(inode), encoded); err != nil {
			return err
		}
		if err := deleteXattrs(tx, inode); err != nil {
			return err
		}
		return putXattrs(tx, inode, attrs)
	}); err != nil {
		return Entry{}, err
	}
	n.mu.Lock()
	n.publishEntryLocked(entry)
	n.acceptTimesLocked(inode, stamp, true, true)
	n.recordChangeLocked(false, Dentry{}, Dentry{}, inode)
	n.mu.Unlock()
	entry.Chunks, entry.Xattrs = nil, nil
	return entry, nil
}
