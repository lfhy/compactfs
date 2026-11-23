package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

func unlinkOperation(method string) bool { return method == "unlink" }

// handleUnlink removes one directory entry outside Server.mu.
//
// The state lock admits the session, rejects an in-flight retirement, probes
// the direct write lease, looks up the current entry for the typed policy, and
// retires an idle cache entry. Everything that can block on the backend or on
// a shared-file close then runs after the state lock is released.
//
// The lookup and the entry-version preflight are admission hints, not the
// linearization point: core re-reads the parent/name and revalidates the kind
// and the conditional token inside the final namespace transaction. A normal
// unlink therefore removes the name that is current at the core commit point;
// a caller that raced a replacement removes the replacement only when it
// asked for the untyped operation, and never when it supplied a CAS token.
// The retired cache entry belongs to the inode observed during admission, so a
// replacement published before the commit leaves that close to ordinary
// reference lifecycle rather than to this request.
//
// beginMutationLocked pins both the idle close and the namespace deletion so a
// filesystem-sync or quiesce barrier cannot capture while the unlink is in
// flight. The operation publishes no handle and has no final session-epoch
// revalidation; this matches the other admitted namespace mutations whose
// response may outlive a concurrent session close.
func (s *Server) handleUnlink(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("unlink", q.ReadOnly) {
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
	if err := q.UnlinkKind.Validate(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	versioned, versionedOK := versionedAccess(fs)
	pathVersioned, pathVersionedOK := versionedPathAccess(fs)
	if q.SourceExpected != nil {
		s.mu.Unlock()
		return failure(syscall.EINVAL), nil
	}
	if q.PathGuarded && !pathVersionedOK {
		s.mu.Unlock()
		return failure(syscall.ENOTSUP), nil
	}
	if q.Ancestry != nil && !q.PathGuarded || len(q.Ancestry) > 256 {
		s.mu.Unlock()
		return failure(syscall.EINVAL), nil
	}
	var expected meta.EntryVersion
	conditional := q.Expected != nil
	if conditional {
		if !versionedOK {
			s.mu.Unlock()
			return failure(syscall.ENOTSUP), nil
		}
		if q.PathGuarded && len(q.Ancestry) == 0 && q.Parent != 1 {
			s.mu.Unlock()
			return failure(syscall.EINVAL), nil
		}
		if q.Expected.IsZero() {
			s.mu.Unlock()
			return failure(meta.ErrVersionConflict), nil
		}
		if err := checkExpectedVersion(ctx, versioned, q.Parent, q.Name, *q.Expected); err != nil {
			s.mu.Unlock()
			return failure(err), nil
		}
		expected = *q.Expected
	} else if q.PathGuarded {
		s.mu.Unlock()
		return failure(syscall.EINVAL), nil
	}
	entry, err := fs.Lookup(ctx, q.Parent, q.Name)
	if err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	if err := q.UnlinkKind.Check(entry.Kind); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	if s.retiringFileLocked(entry.Inode) {
		s.mu.Unlock()
		return failure(syscall.EAGAIN), nil
	}
	var idle *sharedFile
	if f := s.files[entry.Inode]; f != nil {
		if s.liveLease(f) {
			s.mu.Unlock()
			return failure(syscall.EAGAIN), nil
		}
		if entry.Nlink <= 1 && f.refs == 0 {
			// Only an idle cache entry is retired. It owns no remote handle
			// which could gain a lease while CloseLocal runs, and open waits on
			// retiring instead of attaching to a DataFile being closed.
			f.retiring = true
			idle = f
		}
	}
	if err := s.beginMutationLocked(); err != nil {
		if idle != nil {
			idle.retiring = false
		}
		s.mu.Unlock()
		return failure(err), nil
	}
	parent, name, kind, inode := q.Parent, q.Name, q.UnlinkKind, entry.Inode
	ancestry := q.Ancestry
	pathGuarded := q.PathGuarded
	s.mu.Unlock()
	defer s.endMutation()

	if idle != nil {
		idle.mu.Lock()
		err = idle.file.CloseLocal(ctx)
		idle.mu.Unlock()
		s.mu.Lock()
		if current := s.files[inode]; current == idle {
			if err != nil {
				// A failed close remains cached for a later retry, matching the
				// open-eviction path. No namespace mutation may proceed.
				idle.retiring = false
			} else {
				delete(s.files, inode)
			}
		}
		s.mu.Unlock()
		if err != nil {
			return failure(err), nil
		}
	}

	if conditional {
		if pathGuarded {
			return failure(pathVersioned.UnlinkEntryPathCAS(ctx, parent, name, kind, expected, ancestry)), nil
		}
		return failure(versioned.UnlinkEntryCAS(ctx, parent, name, kind, expected)), nil
	}
	return failure(fs.Unlink(ctx, parent, name, kind)), nil
}
