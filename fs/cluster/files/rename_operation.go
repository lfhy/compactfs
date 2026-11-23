package files

import (
	"context"
	"errors"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

func renameEntryOperation(method string) bool { return method == "rename_entry" }

// closeRetiredFile closes one idle cache entry that admission marked retiring
// under Server.mu. The caller must not hold any sharedFile.mu: this helper takes
// only the retired file's mutex and reacquires Server.mu afterwards, so the
// f.mu -> Server.mu order is never nested inside another file lock.
//
// A failed close clears retiring and leaves the entry cached for a later retry;
// the namespace mutation must not proceed. A successful close removes the entry
// only while the cache still maps the inode to this exact shared file.
func (s *Server) closeRetiredFile(ctx context.Context, inode uint64, f *sharedFile) error {
	f.mu.Lock()
	err := f.file.CloseLocal(ctx)
	f.mu.Unlock()
	s.mu.Lock()
	if current := s.files[inode]; current == f {
		if err != nil {
			f.retiring = false
		} else {
			delete(s.files, inode)
		}
	}
	s.mu.Unlock()
	return err
}

// handleRenameEntry moves or exchanges a named entry outside Server.mu.
//
// Admission runs under Server.mu: session/quiesce checks, typed flag and CAS
// capability validation, the current source/destination lookup, the retiring
// and direct-lease probes, the entry-version preflight, and the retirement of an
// idle destination cache entry. Everything that can block on the backend then
// runs after the state lock is released, pinned by one mutation counter:
//
//  1. the retired destination CloseLocal (only that file's mutex),
//  2. the source Sync (only that file's mutex),
//  3. the real core rename/Exchange/CAS commit.
//
// The source mutex stays held across the namespace commit, exactly as before:
// local handles cache whole entries, so a direct write must not flush a stale
// name between the flush and the rename.
//
// The preflight lookup and version checks are admission hints, not the
// linearization point. Core re-reads parent/name and revalidates the typed entry
// and both CAS tokens inside the final namespace transaction. The retired
// destination belongs to the inode observed during admission: when the name is
// replaced before the commit, the final transaction decides what is removed and
// the cache close only affects the inode this request probed.
func (s *Server) handleRenameEntry(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("rename_entry", q.ReadOnly) {
		s.mu.Unlock()
		return failure(syscall.EBUSY), nil
	}
	if v, ok := s.sessions[q.Session]; ok && v.principal != p.ID {
		s.mu.Unlock()
		return failure(syscall.EACCES), nil
	} else if ok && v.closing {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	if _, ok := s.sessions[q.Session]; !ok && len(s.sessions) >= s.cfg.MaxHandles {
		s.mu.Unlock()
		return failure(syscall.EMFILE), nil
	}
	s.touchSession(q.Session, p.ID)
	fs := s.cfg.FileSystem
	if err := meta.ValidateRenameFlags(q.RenameFlags); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	versioned, versionedOK := versionedAccess(fs)
	pathVersioned, pathVersionedOK := versionedPathAccess(fs)
	if q.PathGuarded && !pathVersionedOK {
		s.mu.Unlock()
		return failure(syscall.ENOTSUP), nil
	}
	if q.Ancestry != nil && !q.PathGuarded || len(q.Ancestry) > 256 {
		s.mu.Unlock()
		return failure(syscall.EINVAL), nil
	}
	var sourceVersion, destinationVersion meta.EntryVersion
	conditional := q.Expected != nil
	if conditional {
		if !versionedOK {
			s.mu.Unlock()
			return failure(syscall.ENOTSUP), nil
		}
		if q.SourceExpected == nil || q.SourceExpected.IsZero() {
			s.mu.Unlock()
			return failure(syscall.EINVAL), nil
		}
		if q.RenameFlags == meta.RenameExchange {
			s.mu.Unlock()
			return failure(meta.ErrRenameFlags), nil
		}
		if q.PathGuarded && len(q.Ancestry) == 0 && (q.Parent != 1 || q.NewParent != 1) {
			s.mu.Unlock()
			return failure(syscall.EINVAL), nil
		}
		if err := checkExpectedVersion(ctx, versioned, q.Parent, q.Name, *q.SourceExpected); err != nil {
			s.mu.Unlock()
			return failure(err), nil
		}
		if err := checkExpectedVersion(ctx, versioned, q.NewParent, q.NewName, *q.Expected); err != nil {
			s.mu.Unlock()
			return failure(err), nil
		}
		sourceVersion = *q.SourceExpected
		destinationVersion = *q.Expected
	} else if q.SourceExpected != nil || q.PathGuarded {
		s.mu.Unlock()
		return failure(syscall.EINVAL), nil
	}
	source, err := fs.Lookup(ctx, q.Parent, q.Name)
	if err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	dst, dstErr := fs.Lookup(ctx, q.NewParent, q.NewName)
	if dstErr != nil && !errors.Is(dstErr, meta.ErrNotFound) {
		s.mu.Unlock()
		return failure(dstErr), nil
	}
	if q.RenameFlags == meta.RenameNoReplace && dstErr == nil {
		s.mu.Unlock()
		return failure(meta.ErrExists), nil
	}
	if q.RenameFlags == meta.RenameExchange && dstErr != nil {
		s.mu.Unlock()
		return failure(dstErr), nil
	}
	if s.retiringFileLocked(source.Inode) {
		s.mu.Unlock()
		return failure(syscall.EAGAIN), nil
	}
	if dstErr == nil && dst.Inode != source.Inode && s.retiringFileLocked(dst.Inode) {
		s.mu.Unlock()
		return failure(syscall.EAGAIN), nil
	}
	// A same-inode rename without a conditional token is a pure namespace
	// move of two names for one inode: it neither replaces a distinct inode
	// nor needs a flush, exactly as before this boundary change.
	sameInodeMove := dstErr == nil && dst.Inode == source.Inode && !conditional
	var sourceFile *sharedFile
	if !sameInodeMove {
		if f := s.files[source.Inode]; f != nil {
			if s.liveLease(f) {
				s.mu.Unlock()
				return failure(syscall.EAGAIN), nil
			}
			sourceFile = f
		}
	}
	var retired *sharedFile
	var retiredInode uint64
	if dstErr == nil && dst.Inode != source.Inode {
		if f := s.files[dst.Inode]; f != nil {
			if s.liveLease(f) {
				s.mu.Unlock()
				return failure(syscall.EAGAIN), nil
			}
			if q.RenameFlags != meta.RenameExchange && dst.Nlink <= 1 && f.refs == 0 {
				// Only an idle cache entry is retired. It owns no remote
				// handle which could gain a lease while CloseLocal runs.
				f.retiring = true
				retired = f
				retiredInode = dst.Inode
			}
		}
	}
	if err := s.beginMutationLocked(); err != nil {
		if retired != nil {
			retired.retiring = false
		}
		s.mu.Unlock()
		return failure(err), nil
	}
	parent, name, newParent, newName := q.Parent, q.Name, q.NewParent, q.NewName
	flags, ancestry, pathGuarded := q.RenameFlags, q.Ancestry, q.PathGuarded
	s.mu.Unlock()
	defer s.endMutation()

	if retired != nil {
		if err := s.closeRetiredFile(ctx, retiredInode, retired); err != nil {
			return failure(err), nil
		}
	}
	if sourceFile != nil {
		sourceFile.mu.Lock()
		defer sourceFile.mu.Unlock()
		if err := sourceFile.file.Sync(ctx, true); err != nil {
			return failure(err), nil
		}
	}

	if conditional {
		if pathGuarded {
			return failure(pathVersioned.RenameEntryPathCAS(ctx, parent, name, newParent, newName, sourceVersion, destinationVersion, ancestry)), nil
		}
		return failure(versioned.RenameEntryCAS(ctx, parent, name, newParent, newName, sourceVersion, destinationVersion)), nil
	}
	return failure(fs.RenameEntryFlags(ctx, parent, name, newParent, newName, flags)), nil
}
