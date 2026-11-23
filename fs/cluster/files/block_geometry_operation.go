package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
)

// blockGeometryOperation identifies the block-volume geometry admission. It
// validates a volume's immutable geometry record and may create the first
// record for a writable, chunk-less file.
func blockGeometryOperation(method string) bool {
	return method == "block.geometry"
}

// handleBlockGeometry validates (or creates) the immutable block-volume
// geometry record outside Server.mu.
//
// core.EnsureBlockGeometry always ends with SyncMetadata. That call may reap
// already-detached orphans and then waits for the metadata engine to flush
// accepted updates and fsync its database. Holding Server.mu across that wait
// serialized every other admission of the same namespace behind metadata disk
// I/O, even though the geometry record is keyed by inode and is never consulted
// by handle, plan or lease bookkeeping.
//
// The state lock therefore only admits the session, applies the existing
// quiesce rule and, for a writable call, takes the mutation pin. Read-only
// calls keep the documented barrier exemption from blockedByQuiesce and stay
// unpinned: they can neither create nor change a record, and the trailing
// metadata sync is the same flush a barrier performs. Only the request's scalar
// inode/size/readOnly fields are needed after the unlock. endMutation is
// deferred for every writable call, so a failed or canceled request releases
// its pin and never leaves the barrier waiting on a dead owner.
func (s *Server) handleBlockGeometry(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("block.geometry", q.ReadOnly) {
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
	readOnly := q.ReadOnly
	if !readOnly {
		if err := s.beginMutationLocked(); err != nil {
			s.mu.Unlock()
			return failure(err), nil
		}
	}
	fs := s.cfg.FileSystem
	inode, size := q.Inode, q.Size
	s.mu.Unlock()
	if !readOnly {
		defer s.endMutation()
	}
	return failure(fs.EnsureBlockGeometry(ctx, inode, size, readOnly)), nil
}
