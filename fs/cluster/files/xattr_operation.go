package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
)

// xattrOperation lists the extended-attribute mutations, which need only
// session admission and the existing active-direct-lease probe before the core
// call.
func xattrOperation(method string) bool {
	return method == "setxattr" || method == "removexattr"
}

// handleXattr applies one extended-attribute mutation outside Server.mu.
//
// The state lock admits the session, keeps the "an active direct lease rejects
// the mutation" probe and takes the capture pin. The core call then runs
// unlocked: it commits a single inode attribute record and never reads or
// writes the handle, plan or lease tables. The value is copied so the unlocked
// call owns its buffer.
//
// The probe stays under the state lock, but a direct write lease granted after
// this admission can still overlap the commit. That overlap is benign: the
// lease protects the data window, an attribute change only advances the inode
// version, and the direct commit re-validates that version and fails closed
// instead of publishing over the newer metadata.
func (s *Server) handleXattr(ctx context.Context, p cluster.Principal, q request, method string) (any, error) {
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
	if f := s.files[q.Inode]; f != nil && s.liveLease(f) {
		s.mu.Unlock()
		return failure(syscall.EAGAIN), nil
	}
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	fs := s.cfg.FileSystem
	inode := q.Inode
	name := string(q.XattrName)
	value := append([]byte(nil), q.XattrValue...)
	flags := q.XattrFlags
	s.mu.Unlock()
	defer s.endMutation()

	if method == "setxattr" {
		return failure(fs.SetXattr(ctx, inode, name, value, flags)), nil
	}
	return failure(fs.RemoveXattr(ctx, inode, name)), nil
}
