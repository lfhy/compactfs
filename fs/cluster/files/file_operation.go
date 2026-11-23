package files

import (
	"context"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

// fileHandleOperation reports whether a request only needs an admitted
// session/handle and the per-inode data-file mutex. Lifecycle-changing methods,
// plan creation, direct writes and global sync deliberately stay on the state
// path. direct.read is included because its snapshot and grant lookup are
// read-only once the handle has been pinned.
func fileHandleOperation(method string) bool {
	switch method {
	case "file.setattr", "file.truncate", "file.discard",
		"file.sync", "file.flush", "file.fsync", "direct.read":
		return true
	default:
		return false
	}
}

func fileHandleReadOnly(method string) bool {
	return method == "direct.read"
}

func fileHandleOperationConflictsWithLease(method string) bool {
	switch method {
	case "file.setattr", "file.truncate", "file.discard":
		return true
	default:
		return false
	}
}

// handleFileOperation executes a handle-bound data operation after admitting
// its session and pinning the shared file with f.mu. The per-file lock is
// acquired while s.mu still protects the handle map and writer-lease checks;
// s.mu is then released before the blocking core call. This preserves the
// existing lock order while allowing unrelated files to make progress.
// Read-only direct plans do not count as mutations, so Quiesce may install its
// barrier while they are in flight; its per-file flush still waits for f.mu.
func (s *Server) handleFileOperation(ctx context.Context, p cluster.Principal, q request, method string) (any, error) {
	readOnly := fileHandleReadOnly(method)
	var tick *time.Ticker
	defer func() {
		if tick != nil {
			tick.Stop()
		}
	}()

	var f *sharedFile
	var admittedEpoch *sessionEpoch
	counted := false
	defer func() {
		if counted {
			s.endMutation()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		if s.closed {
			s.mu.Unlock()
			return failure(syscall.ESHUTDOWN), nil
		}
		if s.quiescing && !readOnly {
			// A capture owns the volume until its callback returns.
			s.mu.Unlock()
			return failure(syscall.EBUSY), nil
		}
		session, ok := s.sessions[q.Session]
		if !ok {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if session.principal != p.ID {
			s.mu.Unlock()
			return failure(syscall.EACCES), nil
		}
		if session.closing {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		h, ok := s.handles[q.Handle]
		if !ok || h.principal != p.ID || h.session != q.Session {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		s.touchSession(q.Session, p.ID)
		if admittedEpoch == nil {
			admittedEpoch = session.epoch
			f = h.file
		} else if session.epoch != admittedEpoch || h.file != f {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if fileHandleOperationConflictsWithLease(method) && s.liveLease(h.file) {
			s.mu.Unlock()
			return failure(syscall.EAGAIN), nil
		}
		if h.file.mu.TryLock() {
			// The core operation runs after s.mu is released, so a later
			// barrier must be able to wait for it before capture. Read-only
			// direct plans mutate no namespace or lease state and are already
			// pinned by f.mu, which the barrier's per-file flush respects.
			if !readOnly {
				if err := s.beginMutationLocked(); err != nil {
					h.file.mu.Unlock()
					s.mu.Unlock()
					return failure(err), nil
				}
				counted = true
			}
			s.mu.Unlock()
			break
		}
		s.mu.Unlock()
		if tick == nil {
			tick = time.NewTicker(time.Millisecond)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-tick.C:
		}
	}
	defer f.mu.Unlock()

	switch method {
	case "file.setattr":
		e, err := f.file.SetAttr(ctx, q.Attr)
		r := failure(err)
		r.Entry = stripEntry(e)
		return r, nil
	case "file.truncate":
		return failure(f.file.Truncate(ctx, q.Size)), nil
	case "file.discard":
		return failure(f.file.Discard(ctx, q.Offset, q.Size)), nil
	case "file.sync":
		return failure(f.file.Sync(ctx, q.Backend)), nil
	case "file.flush":
		if err := f.file.Flush(ctx); err != 0 {
			return failure(err), nil
		}
		return reply{}, nil
	case "file.fsync":
		if err := f.file.Fsync(ctx); err != 0 {
			return failure(err), nil
		}
		return reply{}, nil
	case "direct.read":
		return s.directRead(ctx, p, q, f)
	}
	return nil, cluster.Error(cluster.CodeInvalidArgument, "unknown handle operation")
}
