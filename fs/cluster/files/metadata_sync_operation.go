package files

import (
	"context"

	"github.com/lfhy/compactfs/fs/cluster"
)

// handleMetadataSync flushes the metadata engine without holding Server.mu
// across the potentially slow database flush. It still installs the shared
// mutation barrier: already-admitted namespace, plan and handle mutations drain
// first, while new ones fail with EBUSY until the flush returns. Read-only
// state requests keep running. This preserves the old serialization boundary
// for mutating pages/namespace state without blocking unrelated reads behind a
// queue of bbolt writers.
func (s *Server) handleMetadataSync(ctx context.Context, p cluster.Principal, q request) (any, error) {
	if err := s.admitStorageSync(p, q.Session); err != nil {
		return failure(err), nil
	}
	release, err := s.beginQuiesce(ctx)
	if err != nil {
		return failure(err), nil
	}
	defer release()
	// A close admitted before the barrier may have retired this session while
	// it drained. Revalidate ownership before flushing on its behalf.
	if err := s.admitStorageSync(p, q.Session); err != nil {
		return failure(err), nil
	}
	return failure(s.cfg.FileSystem.SyncMetadata(ctx)), nil
}
