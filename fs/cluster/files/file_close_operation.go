package files

import (
	"context"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func fileCloseOperation(method string) bool {
	switch method {
	case "file.close", "file.close_local", "file.release":
		return true
	default:
		return false
	}
}

// handleFileClose releases s.mu while waiting for the shared-file mutex, then
// revalidates the session epoch and handle/file identity on every attempt.
// After acquiring both locks it deliberately retains s.mu through the core
// close and bookkeeping: an open must not reuse a file being closed. Only the
// mutex wait is cancellable here; the underlying close can still block.
func (s *Server) handleFileClose(ctx context.Context, p cluster.Principal, q request, method string) (any, error) {
	var tick *time.Ticker
	defer func() {
		if tick != nil {
			tick.Stop()
		}
	}()

	var admitted bool
	var admittedEpoch *sessionEpoch
	var f *sharedFile
	counted := false
	defer func() {
		if counted {
			s.endMutation()
		}
	}()
	for {
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		if s.closed {
			s.mu.Unlock()
			return failure(syscall.ESHUTDOWN), nil
		}
		if s.quiescing {
			// Close can retire a file and reap an orphan, which mutates
			// metadata; reload after the capture completes.
			s.mu.Unlock()
			return failure(syscall.EBUSY), nil
		}
		current, ok := s.sessions[q.Session]
		if !ok {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if current.principal != p.ID {
			s.mu.Unlock()
			return failure(syscall.EACCES), nil
		}
		if current.closing {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		h, ok := s.handles[q.Handle]
		if !ok || h.principal != p.ID || h.session != q.Session {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if admitted && (current.epoch != admittedEpoch || h.file != f) {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if !admitted {
			admitted = true
			admittedEpoch = current.epoch
			f = h.file
		}
		s.touchSession(q.Session, p.ID)
		if f.mu.TryLock() {
			// The core close may release an orphan, so a later barrier must
			// wait for this attempt before capture.
			if err := s.beginMutationLocked(); err != nil {
				f.mu.Unlock()
				s.mu.Unlock()
				return failure(err), nil
			}
			counted = true
			defer s.mu.Unlock()
			defer f.mu.Unlock()
			if err := ctx.Err(); err != nil {
				return nil, err
			}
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

	// One shared mutable file survives individual client handles. Close only the
	// final reference; otherwise sync the requested boundary without invalidating it.
	var err error
	if method == "file.release" {
		var e syscall.Errno
		if f.refs == 1 {
			e = f.file.Release(ctx)
		} else {
			e = f.file.Flush(ctx)
		}
		if e != 0 {
			err = e
		}
	} else if f.refs > 1 {
		err = f.file.Sync(ctx, method == "file.close")
	} else if method == "file.close" {
		err = f.file.Close(ctx)
	} else {
		err = f.file.CloseLocal(ctx)
	}
	if err != nil {
		return failure(err), nil
	}
	s.revokeLeases(q.Handle, "")
	delete(s.handles, q.Handle)
	for id, t := range s.plans {
		if t.handle == q.Handle {
			delete(s.plans, id)
		}
	}
	f.refs--
	if f.refs == 0 {
		delete(s.files, f.file.Inode())
	}
	return reply{}, nil
}
