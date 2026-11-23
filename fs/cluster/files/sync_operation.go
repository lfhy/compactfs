package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
)

// handleFilesystemSync establishes the same mutation barrier used by Quiesce
// before flushing shared files and the filesystem. A pre-barrier mutation which
// writes outside s.mu is drained first, while new creates, opens, closes and
// data mutations are rejected. The barrier remains held through the filesystem
// sync, so no newly opened file can escape the durability boundary. Read-only
// state requests continue while the potentially slow syncs run without s.mu.
func (s *Server) handleFilesystemSync(ctx context.Context, p cluster.Principal, q request) (any, error) {
	// Reject a clearly foreign or already-closing session before making other
	// mutations wait behind a barrier.
	if err := s.admitStorageSync(p, q.Session); err != nil {
		return failure(err), nil
	}
	release, err := s.beginQuiesce(ctx)
	if err != nil {
		return failure(err), nil
	}
	defer release()
	// An already-admitted close may have retired this session while the barrier
	// drained. Revalidate under the installed barrier before relying on it.
	if err := s.admitStorageSync(p, q.Session); err != nil {
		return failure(err), nil
	}
	if err := s.flushFilesystem(ctx); err != nil {
		return failure(err), nil
	}
	return reply{}, nil
}

// admitStorageSync validates the caller's session for a storage barrier. Shared
// filesystem and metadata-only syncs reuse it so both reject visibly foreign or
// closing callers before draining unrelated mutations.
func (s *Server) admitStorageSync(p cluster.Principal, session string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return syscall.ESHUTDOWN
	}
	if v, ok := s.sessions[session]; ok {
		if v.principal != p.ID {
			return syscall.EACCES
		}
		if v.closing {
			return syscall.EBADF
		}
	} else if len(s.sessions) >= s.cfg.MaxHandles {
		return syscall.EMFILE
	}
	s.touchSession(session, p.ID)
	return nil
}

func (s *Server) flushFilesystem(ctx context.Context) error {
	if err := s.syncSharedFiles(ctx); err != nil {
		return err
	}
	if s.cfg.FileSystem.HasWriteback() {
		return s.cfg.FileSystem.Sync(ctx)
	}
	return s.cfg.FileSystem.SyncMetadata(ctx)
}
