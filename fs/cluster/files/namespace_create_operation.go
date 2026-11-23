package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

// namespaceCreateOperation lists the creation methods which consult only
// session admission: they add one new directory entry and never inspect open
// handles, transfer plans or writer leases.
func namespaceCreateOperation(method string) bool {
	switch method {
	case "create", "mknod", "symlink":
		return true
	}
	return false
}

// handleNamespaceCreate runs one directory-entry creation outside Server.mu.
// The state lock only admits the session and takes the capture pin; the
// metadata commit itself is owned by the namespace store, which already
// serializes conflicting names.
//
// The operation is counted as a mutation so a filesystem-sync or quiesce
// barrier cannot capture while a new entry is still being committed, which
// matches the old behaviour of running the commit under Server.mu.
func (s *Server) handleNamespaceCreate(ctx context.Context, p cluster.Principal, q request, method string) (any, error) {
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
	s.touchSession(q.Session, p.ID)
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	s.mu.Unlock()
	defer s.endMutation()

	fs := s.cfg.FileSystem
	var (
		entry meta.Entry
		err   error
	)
	switch method {
	case "create":
		entry, err = fs.Create(ctx, q.Parent, q.Name, q.Kind, q.Mode, q.UID, q.GID)
	case "mknod":
		entry, err = fs.CreateDevice(ctx, q.Parent, q.Name, q.Kind, q.Mode, q.UID, q.GID, q.Rdev)
	case "symlink":
		entry, err = fs.Symlink(ctx, q.Parent, q.Name, string(q.Target), q.UID, q.GID)
	}
	result := failure(err)
	result.Entry = stripEntry(entry)
	return result, nil
}
