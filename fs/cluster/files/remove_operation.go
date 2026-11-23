package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
)

func removeOperation(method string) bool { return method == "remove" }

// handleRemove admits one inode-only removal under a short state lock, keeps
// the idle shared-file close and lease probe in that admission, then executes
// the core namespace mutation after releasing Server.mu. remove carries no
// expected name or version: it removes the inode's canonical link at the core
// commit point, so a caller that loses the response must not replay it.
//
// beginMutationLocked pins the admitted core call so a filesystem-sync or
// quiesce barrier cannot capture while the namespace deletion is in flight.
// The operation does not publish a handle and therefore has no final session
// epoch revalidation; this matches other admitted namespace mutations whose
// response may outlive a concurrent session close.
func (s *Server) handleRemove(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("remove", q.ReadOnly) {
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
	entry, err := fs.GetAttr(ctx, q.Inode)
	if err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	if f := s.files[q.Inode]; f != nil && s.liveLease(f) {
		s.mu.Unlock()
		return failure(syscall.EAGAIN), nil
	}
	var idle *sharedFile
	if f := s.files[q.Inode]; f != nil && f.refs == 0 && entry.Nlink <= 1 {
		// Only an idle cache entry is retired here. It has no remote handle
		// which could gain a new lease while CloseLocal runs, and open waits
		// on retiring instead of attaching to a DataFile being closed.
		f.retiring = true
		idle = f
	}
	if err := s.beginMutationLocked(); err != nil {
		if idle != nil {
			idle.retiring = false
		}
		s.mu.Unlock()
		return failure(err), nil
	}
	s.mu.Unlock()
	defer s.endMutation()

	if idle != nil {
		idle.mu.Lock()
		err = idle.file.CloseLocal(ctx)
		idle.mu.Unlock()
		s.mu.Lock()
		if current := s.files[q.Inode]; current == idle {
			if err != nil {
				// A failed close remains cached for a later retry, matching
				// the open-eviction path. No namespace mutation may proceed.
				idle.retiring = false
			} else {
				delete(s.files, q.Inode)
			}
		}
		s.mu.Unlock()
		if err != nil {
			return failure(err), nil
		}
	}

	return failure(fs.Remove(ctx, q.Inode)), nil
}
