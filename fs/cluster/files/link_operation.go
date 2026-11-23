package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
)

// linkOperation identifies the hard-link mutation, whose only server-side
// state dependency is the active direct-lease probe on the target inode.
func linkOperation(method string) bool {
	return method == "link"
}

// handleLink creates one hard link outside Server.mu.
//
// The state lock admits the session, keeps the "an active direct lease rejects
// a new name" probe and takes the capture pin. core.Link then commits the new
// dentry together with the inode and directory timestamps in one
// meta.Namespace transaction under mutationMu. It never reads or writes the
// handle, plan or reference tables, and it does not need f.mu because a
// sharedFile caches no entry that a link would invalidate.
//
// The probe stays under the state lock, but a direct write lease granted after
// this admission can still overlap the commit. That overlap is benign: the
// link only advances inode and directory versions, and direct.commit
// re-validates the complete external version and fails closed instead of
// publishing over the newer metadata.
func (s *Server) handleLink(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("link", q.ReadOnly) {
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
	if f := s.files[q.Inode]; f != nil && s.liveLease(f) {
		s.mu.Unlock()
		return failure(syscall.EAGAIN), nil
	}
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	fs := s.cfg.FileSystem
	inode, parent, name := q.Inode, q.Parent, q.Name
	s.mu.Unlock()
	defer s.endMutation()

	entry, err := fs.Link(ctx, inode, parent, name)
	r := failure(err)
	r.Entry = stripEntry(entry)
	return r, nil
}
