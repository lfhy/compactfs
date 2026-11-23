package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
)

func renameOperation(method string) bool { return method == "rename" }

// handleRename moves an inode to a new name outside Server.mu.
//
// Admission keeps the same session/quiesce gates, the retiring probe on the
// source and on a distinct destination, the direct-lease probes, and the lookup
// that decides whether a destination cache entry must be retired. The idle
// destination close, the source Sync and the inode rename then run outside the
// state lock under one mutation pin.
//
// The source mutex is held across the namespace commit so an HTTP direct write
// cannot flush a stale cached name after the inode moved. The destination close
// runs before the source Sync: a failure there aborts before any namespace
// work, and a later source failure only means the replaced inode's idle cache
// entry was already closed while the namespace stayed unchanged.
//
// The linearization point is the core inode rename: it moves the canonical name
// current at commit and retires a replaced destination. The admission lookup of
// the destination is only used to decide whom to retire; the final transaction
// re-reads it.
func (s *Server) handleRename(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("rename", q.ReadOnly) {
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
	if s.retiringFileLocked(q.Inode) {
		s.mu.Unlock()
		return failure(syscall.EAGAIN), nil
	}
	var sourceFile *sharedFile
	if f := s.files[q.Inode]; f != nil {
		if s.liveLease(f) {
			s.mu.Unlock()
			return failure(syscall.EAGAIN), nil
		}
		sourceFile = f
	}
	var retired *sharedFile
	var retiredInode uint64
	if dst, err := fs.Lookup(ctx, q.Parent, q.Name); err == nil && dst.Inode != q.Inode {
		if s.retiringFileLocked(dst.Inode) {
			s.mu.Unlock()
			return failure(syscall.EAGAIN), nil
		}
		if f := s.files[dst.Inode]; f != nil {
			if s.liveLease(f) {
				s.mu.Unlock()
				return failure(syscall.EAGAIN), nil
			}
			if f.refs == 0 && dst.Nlink <= 1 {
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
	parent, name := q.Parent, q.Name
	inode := q.Inode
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
	return failure(fs.Rename(ctx, inode, parent, name)), nil
}
