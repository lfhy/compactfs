package files

import (
	"context"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func openOperation(method string) bool { return method == "open" }

// retiringFileLocked reports whether inode has a cache entry whose idle
// eviction is closing the DataFile outside Server.mu. Namespace mutations must
// fail with EAGAIN instead of bypassing CloseLocal: waiting for f.mu while
// holding s.mu would deadlock with eviction, which releases f.mu before
// reacquiring s.mu.
func (s *Server) retiringFileLocked(inode uint64) bool {
	f := s.files[inode]
	return f != nil && f.retiring
}

// handleOpen admits an existing inode on a short state lock, opens it outside
// Server.mu, and publishes the shared file and handle under a final short lock.
// The core OpenData call must not run under Server.mu: it takes the core
// topology/open gates and namespace locks, and unrelated namespace work must be
// able to proceed while it waits.
//
// The admission reserves one handle slot (pendingHandles) so concurrent opens
// cannot overshoot MaxHandles while their core calls are in flight. The final
// publication revalidates the session epoch and closing state. A session close
// or expiry admitted during the core call therefore rejects the new handle and
// closes the fresh DataFile under the mutation pin instead of leaving a handle
// that the close snapshot has already passed.
func (s *Server) handleOpen(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("open", q.ReadOnly) {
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
	current = s.touchSession(q.Session, p.ID)
	epoch := current.epoch
	if len(s.handles)+len(s.references)+s.pendingHandles >= s.cfg.MaxHandles {
		s.mu.Unlock()
		return failure(syscall.EMFILE), nil
	}
	// Allocate the handle identity before doing any work that could fail after
	// a shared file becomes visible. Nobody can observe an unpublished handle.
	id, err := cluster.NewSecret()
	if err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	counted := true
	s.pendingHandles++
	pending := true
	defer func() {
		if counted {
			s.endMutation()
		}
	}()
	defer func() {
		if pending {
			s.mu.Lock()
			s.pendingHandles--
			s.mu.Unlock()
		}
	}()

	// A cached file can be joined without touching the core. If an idle cache
	// entry is being retired by another open, wait for that owner to finish so
	// this request never attaches to a file whose CloseLocal is in flight.
	tried := make(map[uint64]struct{})
	for {
		f := s.files[q.Inode]
		if f != nil && !f.retiring {
			s.pendingHandles--
			pending = false
			s.handles[id] = remoteHandle{file: f, principal: p.ID, session: q.Session}
			f.refs++
			s.mu.Unlock()
			return reply{Handle: id, Entry: meta.Entry{Inode: q.Inode}}, nil
		}
		if f != nil {
			s.mu.Unlock()
			if err := waitOpenRetry(ctx); err != nil {
				return nil, err
			}
			if err := lockContext(ctx, &s.mu); err != nil {
				return nil, err
			}
			if refusal := s.dataHandleAdmissionRefusalLocked(p, q, epoch); refusal != 0 {
				s.mu.Unlock()
				return failure(refusal), nil
			}
			continue
		}
		if len(s.files)+s.pendingFiles < s.cfg.MaxHandles {
			s.mu.Unlock()
			break
		}
		// The handle budget normally makes this legacy idle-file eviction
		// unreachable: every cached entry owns a handle reference, so files
		// cannot outnumber live handles. Keep the defence, but close the
		// victim outside Server.mu and mark it retiring so another open cannot
		// attach while CloseLocal is in flight.
		s.mu.Unlock()
		if err := s.evictIdleOpenFile(ctx, tried); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if err == syscall.EMFILE {
				return failure(err), nil
			}
			// The failed victim remains cached for a later retry; try another.
		}
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		if refusal := s.dataHandleAdmissionRefusalLocked(p, q, epoch); refusal != 0 {
			s.mu.Unlock()
			return failure(refusal), nil
		}
	}

	data, err := s.cfg.FileSystem.OpenData(ctx, q.Inode)
	if err != nil {
		return failure(err), nil
	}
	if data == nil || data.Inode() != q.Inode {
		cleanupOpenedData(ctx, data)
		return failure(syscall.EINVAL), nil
	}
	if err := ctx.Err(); err != nil {
		cleanupOpenedData(ctx, data)
		return nil, err
	}

	for {
		if err := lockContext(ctx, &s.mu); err != nil {
			cleanupOpenedData(ctx, data)
			return nil, err
		}
		if refusal := s.dataHandleAdmissionRefusalLocked(p, q, epoch); refusal != 0 {
			s.mu.Unlock()
			cleanupOpenedData(ctx, data)
			return failure(refusal), nil
		}
		f := s.files[q.Inode]
		if f != nil && f.retiring {
			s.mu.Unlock()
			if err := waitOpenRetry(ctx); err != nil {
				cleanupOpenedData(ctx, data)
				return nil, err
			}
			continue
		}
		s.pendingHandles--
		pending = false
		if len(s.handles)+len(s.references) >= s.cfg.MaxHandles {
			s.mu.Unlock()
			cleanupOpenedData(ctx, data)
			return failure(syscall.EMFILE), nil
		}
		if f != nil {
			s.handles[id] = remoteHandle{file: f, principal: p.ID, session: q.Session}
			f.refs++
			s.mu.Unlock()
			// The core Open was only needed to race with another publisher.
			// The shared file now owns its own DataFile; close the duplicate
			// wrapper outside the state lock.
			cleanupOpenedData(ctx, data)
			return reply{Handle: id, Entry: meta.Entry{Inode: q.Inode}}, nil
		}
		f = &sharedFile{file: data}
		s.files[q.Inode] = f
		s.handles[id] = remoteHandle{file: f, principal: p.ID, session: q.Session}
		f.refs++
		s.mu.Unlock()
		return reply{Handle: id, Entry: meta.Entry{Inode: q.Inode}}, nil
	}
}

// dataHandleAdmissionRefusalLocked revalidates an already admitted open or
// create_data after it has released Server.mu. Quiescing is deliberately not a
// refusal: the mutation pin makes the capture wait for this operation, and
// publishing the shared file before endMutation keeps it in the final sync
// snapshot.
func (s *Server) dataHandleAdmissionRefusalLocked(p cluster.Principal, q request, epoch *sessionEpoch) syscall.Errno {
	if s.closed {
		return syscall.ESHUTDOWN
	}
	current, ok := s.sessions[q.Session]
	if !ok || current.epoch != epoch {
		return syscall.EBADF
	}
	if current.principal != p.ID {
		return syscall.EACCES
	}
	if current.closing {
		return syscall.EBADF
	}
	return 0
}

func waitOpenRetry(ctx context.Context) error {
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// cleanupOpenedData closes an unpublished DataFile after the request context
// may already be canceled. CloseLocal owns a real sync and must not be driven
// by an expired request context.
func cleanupOpenedData(ctx context.Context, data core.DataFile) {
	if data == nil {
		return
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = data.CloseLocal(cleanup)
}

// evictIdleOpenFile closes one zero-reference cache entry for an open which
// needs a new shared file. The victim is marked retiring under Server.mu but
// CloseLocal runs under only f.mu, so unrelated namespace work and lookups keep
// progressing. A failed close clears retiring and leaves the entry cached for a
// later attempt.
func (s *Server) evictIdleOpenFile(ctx context.Context, tried map[uint64]struct{}) error {
	s.mu.Lock()
	var (
		victimID uint64
		victim   *sharedFile
	)
	for id, f := range s.files {
		if _, skip := tried[id]; skip {
			continue
		}
		if f.refs == 0 && !f.retiring {
			victimID, victim = id, f
			break
		}
	}
	if victim == nil {
		s.mu.Unlock()
		return syscall.EMFILE
	}
	victim.retiring = true
	s.mu.Unlock()

	victim.mu.Lock()
	err := victim.file.CloseLocal(ctx)
	victim.mu.Unlock()

	s.mu.Lock()
	if err == nil {
		if s.files[victimID] == victim {
			delete(s.files, victimID)
		}
	} else if s.files[victimID] == victim {
		victim.retiring = false
		tried[victimID] = struct{}{}
	}
	s.mu.Unlock()
	return err
}
