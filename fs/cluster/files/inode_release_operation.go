package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
)

// handleInodeRelease closes one retained inode reference outside Server.mu.
// The reference itself owns the metadata lifetime and core Close is
// idempotent, so a concurrent session close or retry may close the same object.
// The map entry is removed only after a successful close, leaving failures
// retryable. The operation is counted as a mutation because releasing the last
// metadata owner may reap an orphan.
func (s *Server) handleInodeRelease(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.quiescing {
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
	r, ok := s.references[q.Handle]
	if !ok || r.principal != p.ID || r.session != q.Session {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	s.touchSession(q.Session, p.ID)
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	s.mu.Unlock()
	defer s.endMutation()

	if err := r.reference.Close(ctx); err != nil {
		return failure(err), nil
	}

	s.mu.Lock()
	if current, ok := s.references[q.Handle]; ok && current.principal == r.principal && current.session == r.session {
		delete(s.references, q.Handle)
	}
	s.mu.Unlock()
	return reply{}, nil
}
