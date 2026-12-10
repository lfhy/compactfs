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
		if !ok {
			// A successful whole-file final may have closed the handle before its
			// response was lost. Only the exact authenticated close retry is
			// idempotent; the tombstone cannot admit reads, writes, leases or a
			// different session/principal.
			if method == "file.close" && s.closedHandleMatchesLocked(q.Handle, p.ID, q.Session) {
				s.touchSession(q.Session, p.ID)
				s.mu.Unlock()
				return reply{}, nil
			}
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if h.principal != p.ID || h.session != q.Session {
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

	err := s.closeHandleLocked(ctx, q, f, method)
	if err != nil {
		return failure(err), nil
	}
	if method == "file.close" {
		// A successful ordinary close can also lose its ACK. Remember this exact
		// handle so a retry converges; this is the fallback path used when the
		// whole-file capability is unavailable.
		s.rememberClosedHandleLocked(q.Handle, p.ID, q.Session)
	}
	return reply{}, nil
}

// rememberClosedHandleLocked records one successful file.close or whole-file
// final close for exact retry idempotency. The FIFO is bounded by MaxHandles;
// the map and slice are protected by Server.mu.
func (s *Server) rememberClosedHandleLocked(handle, principal, session string) {
	if s == nil || handle == "" {
		return
	}
	if s.closedHandles == nil {
		s.closedHandles = make(map[string]closedHandleTombstone)
	}
	if _, ok := s.closedHandles[handle]; ok {
		return
	}
	limit := s.cfg.MaxHandles
	if limit < 1 {
		limit = 1
	}
	for len(s.closedHandles) >= limit && len(s.closedHandleFIFO) > 0 {
		oldest := s.closedHandleFIFO[0]
		s.closedHandleFIFO = s.closedHandleFIFO[1:]
		delete(s.closedHandles, oldest)
	}
	s.closedHandles[handle] = closedHandleTombstone{principal: principal, session: session}
	s.closedHandleFIFO = append(s.closedHandleFIFO, handle)
}

func (s *Server) closedHandleMatchesLocked(handle, principal, session string) bool {
	t, ok := s.closedHandles[handle]
	return ok && t.principal == principal && t.session == session
}

func (s *Server) forgetSessionClosedHandlesLocked(session string) {
	if len(s.closedHandles) == 0 {
		return
	}
	for handle, t := range s.closedHandles {
		if t.session == session {
			delete(s.closedHandles, handle)
		}
	}
	kept := s.closedHandleFIFO[:0]
	for _, handle := range s.closedHandleFIFO {
		if _, ok := s.closedHandles[handle]; ok {
			kept = append(kept, handle)
		}
	}
	s.closedHandleFIFO = kept
}

// closeHandleLocked executes the original per-handle close lifecycle while
// Server.mu and f.mu are held. The caller must already have validated the
// session, epoch and handle identity. It is shared by file.close-family RPCs
// and the optional whole-file final request so both paths use the same fresh
// core Sync/Close and reference cleanup.
func (s *Server) closeHandleLocked(ctx context.Context, q request, f *sharedFile, method string) error {
	if err := closeHandleFileLocked(ctx, f, method); err != nil {
		return err
	}
	s.finishClosedHandleLocked(q, f)
	return nil
}

// closeHandleFileLocked performs only the core file lifecycle call. Current
// callers still hold Server.mu and f.mu; the separation makes their ownership
// explicit and ensures state bookkeeping runs only after the blocking
// Sync/Close succeeds.
func closeHandleFileLocked(ctx context.Context, f *sharedFile, method string) error {
	// One shared mutable file survives individual client handles. Close only the
	// final reference; otherwise sync the requested boundary without invalidating it.
	if method == "file.release" {
		var e syscall.Errno
		if f.refs == 1 {
			e = f.file.Release(ctx)
		} else {
			e = f.file.Flush(ctx)
		}
		if e != 0 {
			return e
		}
	} else if f.refs > 1 {
		return f.file.Sync(ctx, method == "file.close")
	} else if method == "file.close" {
		return f.file.Close(ctx)
	} else {
		if err := f.file.CloseLocal(ctx); err != nil {
			return err
		}
	}
	return nil
}

// finishClosedHandleLocked commits the in-memory close bookkeeping after the
// core file call succeeded. Server.mu and f.mu must both be held by the caller.
func (s *Server) finishClosedHandleLocked(q request, f *sharedFile) {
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
}
