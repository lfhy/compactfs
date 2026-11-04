package pebble

import (
	"bytes"
	"context"
	"errors"
	"math"
	"time"

	pdb "github.com/cockroachdb/pebble/v2"
	"github.com/lfhy/compactfs/fs/meta"
)

func resolve(g getter, parent uint64, name string) (Attr, error) {
	ino, kind, err := getDentry(g, parent, name)
	if err != nil {
		return Attr{}, err
	}
	a, err := getAttr(g, ino)
	if err == nil && a.Kind != kind {
		err = ErrCorrupt
	}
	return a, err
}

func isEmpty(b *pdb.Batch, inode uint64) (bool, error) {
	prefix := dentryKey(inode, "")
	it, err := b.NewIter(&pdb.IterOptions{LowerBound: prefix})
	if err != nil {
		return false, err
	}
	hasEntry := it.SeekGE(prefix) && bytes.HasPrefix(it.Key(), prefix)
	return !hasEntry, errors.Join(it.Error(), it.Close())
}

func touchParent(b *pdb.Batch, inode uint64, links int, now int64) error {
	a, err := directory(b, inode)
	if err != nil {
		return err
	}
	count := int64(a.Nlink) + int64(links)
	if count < 2 || count > math.MaxUint32 {
		return ErrCorrupt
	}
	a.Nlink = uint32(count)
	a.Mtime, a.Ctime = now, now
	return putAttr(b, a)
}

func retire(b *pdb.Batch, a Attr, now int64) error {
	if a.Kind == meta.KindDirectory || a.Nlink == 1 {
		return b.Delete(inodeKey(a.Inode), nil)
	}
	a.Nlink--
	a.Ctime = now
	return putAttr(b, a)
}

func (s *Store) Link(ctx context.Context, inode, parent uint64, name string) error {
	if !validName(name) {
		return meta.ErrInvalidName
	}
	return s.write(ctx, func(b *pdb.Batch) error {
		a, err := getAttr(b, inode)
		if err != nil {
			return err
		}
		if a.Kind == meta.KindDirectory {
			return meta.ErrIsDirectory
		}
		if _, err := directory(b, parent); err != nil {
			return err
		}
		if _, _, err := getDentry(b, parent, name); !errors.Is(err, meta.ErrNotFound) {
			if err == nil {
				return meta.ErrExists
			}
			return err
		}
		if a.Nlink == math.MaxUint32 {
			return errors.New("file link count exhausted")
		}
		a.Nlink++
		a.Ctime = time.Now().UnixNano()
		if err := putAttr(b, a); err != nil {
			return err
		}
		if err := putDentry(b, parent, name, a); err != nil {
			return err
		}
		return touchParent(b, parent, 0, a.Ctime)
	})
}

func (s *Store) Unlink(ctx context.Context, parent uint64, name string) error {
	return s.remove(ctx, parent, name, false)
}

func (s *Store) Rmdir(ctx context.Context, parent uint64, name string) error {
	return s.remove(ctx, parent, name, true)
}

func (s *Store) remove(ctx context.Context, parent uint64, name string, dir bool) error {
	if !validName(name) {
		return meta.ErrInvalidName
	}
	return s.write(ctx, func(b *pdb.Batch) error {
		if _, err := directory(b, parent); err != nil {
			return err
		}
		a, err := resolve(b, parent, name)
		if err != nil {
			return err
		}
		if dir && a.Kind != meta.KindDirectory {
			return meta.ErrNotDirectory
		}
		if !dir && a.Kind == meta.KindDirectory {
			return meta.ErrIsDirectory
		}
		linkDelta := 0
		if dir {
			empty, err := isEmpty(b, a.Inode)
			if err != nil {
				return err
			}
			if !empty {
				return ErrNotEmpty
			}
			linkDelta = -1
		}
		now := time.Now().UnixNano()
		if err := retire(b, a, now); err != nil {
			return err
		}
		if err := b.Delete(dentryKey(parent, name), nil); err != nil {
			return err
		}
		return touchParent(b, parent, linkDelta, now)
	})
}

// Rename atomically replaces a compatible destination. Renaming either of two
// hard links to the same inode is a no-op. Directory parent/link-count changes
// and replacement retirement belong to the same indexed batch.
func (s *Store) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string) error {
	if !validName(oldName) || !validName(newName) {
		return meta.ErrInvalidName
	}
	return s.write(ctx, func(b *pdb.Batch) error {
		if _, err := directory(b, oldParent); err != nil {
			return err
		}
		if _, err := directory(b, newParent); err != nil {
			return err
		}
		source, err := resolve(b, oldParent, oldName)
		if err != nil {
			return err
		}
		if oldParent == newParent && oldName == newName {
			return nil
		}
		target, targetErr := resolve(b, newParent, newName)
		if targetErr != nil && !errors.Is(targetErr, meta.ErrNotFound) {
			return targetErr
		}
		if targetErr == nil && target.Inode == source.Inode {
			return nil
		}
		if source.Kind == meta.KindDirectory {
			p := newParent
			for depth := 0; ; depth++ {
				if err := ctx.Err(); err != nil {
					return err
				}
				if p == source.Inode {
					return ErrCycle
				}
				if p == 1 {
					break
				}
				if depth >= 1<<20 {
					return ErrCorrupt
				}
				a, err := directory(b, p)
				if err != nil {
					return err
				}
				p = a.Parent
			}
		}
		now := time.Now().UnixNano()
		if targetErr == nil {
			if source.Kind != target.Kind {
				if source.Kind == meta.KindDirectory {
					return meta.ErrNotDirectory
				}
				return meta.ErrIsDirectory
			}
			if target.Kind == meta.KindDirectory {
				empty, err := isEmpty(b, target.Inode)
				if err != nil {
					return err
				}
				if !empty {
					return ErrNotEmpty
				}
				if err := touchParent(b, newParent, -1, now); err != nil {
					return err
				}
			}
			if err := retire(b, target, now); err != nil {
				return err
			}
		}
		if source.Kind == meta.KindDirectory {
			source.Parent = newParent
			if oldParent != newParent {
				if err := touchParent(b, oldParent, -1, now); err != nil {
					return err
				}
				if err := touchParent(b, newParent, 1, now); err != nil {
					return err
				}
			}
		}
		if err := b.Delete(dentryKey(oldParent, oldName), nil); err != nil {
			return err
		}
		if err := putDentry(b, newParent, newName, source); err != nil {
			return err
		}
		source.Ctime = now
		if err := putAttr(b, source); err != nil {
			return err
		}
		if err := touchParent(b, oldParent, 0, now); err != nil {
			return err
		}
		return touchParent(b, newParent, 0, now)
	})
}
