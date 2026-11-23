package files

import (
	"context"
	"math"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
)

// directRead issues a read plan while only the caller's shared file mutex is
// pinned. Snapshotting the external file and resolving/signing every leaf can
// block on backend I/O; neither needs Server.mu after session and handle
// admission. Writers still use the state path because their lease map, plan
// table and write epoch must change under Server.mu.
func (s *Server) directRead(ctx context.Context, p cluster.Principal, q request, f *sharedFile) (reply, error) {
	if s.cfg.Store == nil {
		return failure(syscall.ENOSYS), nil
	}
	ef, ok := f.file.(externalFile)
	if !ok {
		return failure(syscall.ENOSYS), nil
	}
	cs := int64(s.cfg.FileSystem.ChunkSize())
	if q.Size < 1 || q.Size > int64(s.cfg.MaxIO) {
		return failure(syscall.EINVAL), nil
	}
	if q.Offset < 0 || q.Offset > math.MaxInt64-q.Size || q.Size > cs-q.Offset%cs || q.Offset/cs > math.MaxInt {
		return failure(syscall.EINVAL), nil
	}
	e, err := ef.ExternalSnapshot(ctx)
	if err != nil {
		return failure(err), nil
	}
	dp, err := s.makeDirectPlan(ctx, p, q, f, e, false)
	if err != nil {
		return failure(err), nil
	}
	return reply{Direct: &dp}, nil
}
