package files

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func sessionCloseOperation(method string) bool { return method == "session.close" }

// handleSessionClose admits one close attempt under a short state lock, then
// releases s.mu while waiting for per-file owners. The session is marked
// closing before the attempt begins, so new handle, plan, direct or state
// admissions for it are revoked while unrelated sessions and inodes continue.
//
// closeMu serializes explicit Close and expiry attempts. Failure keeps the
// session, remaining references, handles and plans reachable for a retry.
func (s *Server) handleSessionClose(ctx context.Context, p cluster.Principal, q request) (any, error) {
	counted := false
	defer func() {
		if counted {
			s.endMutation()
		}
	}()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.quiescing {
		// Closing references can reap orphans, which mutates metadata.
		s.mu.Unlock()
		return failure(syscall.EBUSY), nil
	}
	v, ok := s.sessions[q.Session]
	if !ok {
		// Preserve closeSession's orphan-lease cleanup for an unknown id.
		s.revokeLeases("", q.Session)
		s.mu.Unlock()
		return reply{}, nil
	}
	if v.principal != p.ID {
		s.mu.Unlock()
		return failure(syscall.EACCES), nil
	}
	v = s.touchSession(q.Session, p.ID)
	if v.closeMu == nil {
		v.closeMu = &sync.Mutex{}
	}
	ticket := v.closeMu
	if !v.closing {
		v.closing = true
		s.sessions[q.Session] = v
	}
	if err := s.admitSessionCloseLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	counted = true
	s.mu.Unlock()

	if err := lockContext(ctx, ticket); err != nil {
		return nil, err
	}
	defer ticket.Unlock()

	err := s.closeSessionAttempt(ctx, q.Session, v)
	if err != nil {
		return failure(err), nil
	}
	return reply{}, nil
}

// closeSessionAttempt revokes the admission epoch, closes references and then
// drains this session's handles one at a time. The handle path keeps the
// existing s.mu -> f.mu order but releases s.mu while waiting for f.mu, so a
// paused writer does not stop unrelated inodes from being opened or closed.
func (s *Server) closeSessionAttempt(ctx context.Context, id string, v session) error {
	// Rotate once per attempt before any blocking work. A waiting operation
	// that revalidates its admitted epoch is rejected from here on.
	v.epoch = &sessionEpoch{}
	s.mu.Lock()
	current, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		return nil
	}
	if current.closeMu != v.closeMu {
		s.mu.Unlock()
		return syscall.EBADF
	}
	current.epoch = v.epoch
	current.closing = true
	s.sessions[id] = current
	s.revokeLeases("", id)
	s.mu.Unlock()

	var result error
	// References and their Close callbacks are stable under closeMu. Closing
	// them outside s.mu avoids pinning the namespace behind a callback.
	for key, r := range s.referencesSnapshot(id) {
		if err := r.reference.Close(ctx); err != nil {
			result = errors.Join(result, err)
		} else {
			s.mu.Lock()
			if current, ok := s.references[key]; ok && current.session == id {
				delete(s.references, key)
			}
			s.mu.Unlock()
		}
	}

	var tick *time.Ticker
	defer func() {
		if tick != nil {
			tick.Stop()
		}
	}()
	for key, h := range s.handlesSnapshot(id) {
		f := h.file
		finished := false
		for !finished {
			if err := lockContext(ctx, &s.mu); err != nil {
				result = errors.Join(result, err)
				finished = true
				break
			}
			current, ok := s.handles[key]
			if !ok || current.session != id || current.file != f {
				s.mu.Unlock()
				break
			}
			if !f.mu.TryLock() {
				s.mu.Unlock()
				if tick == nil {
					tick = time.NewTicker(time.Millisecond)
				}
				select {
				case <-ctx.Done():
					result = errors.Join(result, ctx.Err())
					finished = true
				case <-tick.C:
				}
				continue
			}
			if f.refs == 1 {
				if err := f.file.CloseLocal(ctx); err != nil {
					result = errors.Join(result, err)
					f.mu.Unlock()
					s.mu.Unlock()
					break
				}
				delete(s.files, f.file.Inode())
			}
			f.refs--
			f.mu.Unlock()
			delete(s.handles, key)
			s.mu.Unlock()
			break
		}
		if finished {
			break
		}
	}

	s.mu.Lock()
	for key, t := range s.plans {
		if t.session == id {
			delete(s.plans, key)
		}
	}
	if result == nil {
		delete(s.sessions, id)
		s.forgetFastRequestsLocked(id)
		s.forgetSessionClosedHandlesLocked(id)
	}
	s.mu.Unlock()
	return result
}

// forgetFastRequestsLocked releases the bounded lifetime replay fence after a
// session has closed. The caller holds Server.mu.
func (s *Server) forgetFastRequestsLocked(session string) {
	if len(s.fastRequests) == 0 {
		return
	}
	prefix := session + "\x00"
	for key := range s.fastRequests {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			delete(s.fastRequests, key)
		}
	}
	filtered := s.fastRequestFIFO[:0]
	for _, key := range s.fastRequestFIFO {
		if _, present := s.fastRequests[key]; present {
			filtered = append(filtered, key)
		}
	}
	s.fastRequestFIFO = filtered
}

func (s *Server) referencesSnapshot(id string) map[string]remoteReference {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]remoteReference)
	for key, r := range s.references {
		if r.session == id {
			out[key] = r
		}
	}
	return out
}

func (s *Server) handlesSnapshot(id string) map[string]remoteHandle {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]remoteHandle)
	for key, h := range s.handles {
		if h.session == id {
			out[key] = h
		}
	}
	return out
}

// closeSession is the direct close entry point used by tests and owned
// lifecycle code. It shares the per-session close ticket with expiry and
// explicit session.close, then drains the surviving owners.
func (s *Server) closeSession(ctx context.Context, id string) error {
	s.mu.Lock()
	v, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		return nil
	}
	if err := s.admitSessionCloseLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	defer s.endMutation()
	if v.closeMu == nil {
		v.closeMu = &sync.Mutex{}
	}
	ticket := v.closeMu
	v.closing = true
	s.sessions[id] = v
	s.mu.Unlock()
	if err := lockContext(ctx, ticket); err != nil {
		return err
	}
	defer ticket.Unlock()
	return s.closeSessionAttempt(ctx, id, v)
}

// expireSession re-checks the idle sample after taking the close ticket. A
// heartbeat or admitted request that refreshed the session means the reaper
// must not close it; an already closing session remains retryable.
func (s *Server) expireSession(ctx context.Context, id string, touched time.Time) error {
	s.mu.Lock()
	v, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		return nil
	}
	if v.closeMu == nil {
		v.closeMu = &sync.Mutex{}
	}
	ticket := v.closeMu
	s.mu.Unlock()
	if err := lockContext(ctx, ticket); err != nil {
		return err
	}
	defer ticket.Unlock()

	s.mu.Lock()
	current, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		return nil
	}
	if current.closeMu != ticket {
		s.mu.Unlock()
		return nil
	}
	if !current.closing && (!current.touched.Equal(touched) || time.Since(current.touched) <= s.cfg.SessionTTL) {
		s.mu.Unlock()
		return nil
	}
	if s.quiescing {
		// Retry after the metadata capture; the session stays idle.
		s.mu.Unlock()
		return nil
	}
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	defer s.endMutation()
	current.closing = true
	s.sessions[id] = current
	s.mu.Unlock()
	return s.closeSessionAttempt(ctx, id, current)
}
