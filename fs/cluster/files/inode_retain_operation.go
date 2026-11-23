package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
)

// handleInodeRetain creates one retained inode reference without holding
// Server.mu across the namespace read. Admission and publication both run
// under the state lock; only the core RetainInode call runs outside it.
//
// The retained reference counts as a mutation while it is being created: the
// core call takes the topology lock, and a failed attempt closes the reference
// again, which may reap an orphan. The filesystem-sync and quiesce barriers
// therefore wait for an in-flight retain instead of capturing concurrently.
//
// Publication revalidates the server, the capture barrier, the session epoch
// and the handle budget. An attempt which lost any of them closes the freshly
// created reference (still under the mutation pin) and reports the admission
// error, so a client never receives a handle the server would not keep.
func (s *Server) handleInodeRetain(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.quiescing {
		s.mu.Unlock()
		return failure(syscall.EBUSY), nil
	}
	current, exists := s.sessions[q.Session]
	if exists && current.principal != p.ID {
		s.mu.Unlock()
		return failure(syscall.EACCES), nil
	}
	if exists && current.closing {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	if !exists && len(s.sessions) >= s.cfg.MaxHandles {
		s.mu.Unlock()
		return failure(syscall.EMFILE), nil
	}
	if len(s.references)+len(s.handles)+s.pendingHandles >= s.cfg.MaxHandles {
		s.mu.Unlock()
		return failure(syscall.EMFILE), nil
	}
	current = s.touchSession(q.Session, p.ID)
	epoch := current.epoch
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	s.mu.Unlock()
	defer s.endMutation()

	provider, ok := s.cfg.FileSystem.(core.InodeRetainer)
	if !ok {
		return failure(syscall.ENOTSUP), nil
	}
	id, err := cluster.NewSecret()
	if err != nil {
		return failure(err), nil
	}
	reference, err := provider.RetainInode(ctx, q.Inode)
	if err != nil {
		return failure(err), nil
	}

	s.mu.Lock()
	var refusal error
	switch {
	case s.closed:
		refusal = syscall.ESHUTDOWN
	case s.quiescing:
		refusal = syscall.EBUSY
	}
	if refusal == nil {
		now, ok := s.sessions[q.Session]
		if !ok || now.principal != p.ID || now.closing || now.epoch != epoch {
			refusal = syscall.EBADF
		}
	}
	if refusal == nil && len(s.references)+len(s.handles)+s.pendingHandles >= s.cfg.MaxHandles {
		refusal = syscall.EMFILE
	}
	if refusal != nil {
		s.mu.Unlock()
		_ = reference.Close(ctx)
		return failure(refusal), nil
	}
	if s.references == nil {
		s.references = make(map[string]remoteReference)
	}
	s.references[id] = remoteReference{reference, p.ID, q.Session}
	s.mu.Unlock()
	return reply{Handle: id}, nil
}
