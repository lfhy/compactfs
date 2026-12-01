package files

import (
	"context"
	"syscall"
	"time"
)

// A filesystem-sync or quiesce barrier is installed under Server.mu and stays
// visible until the shared flush (and, for quiesce, capture) completes. While
// it is visible, admissions which could change namespace, inode metadata, file
// data, plans or leases are rejected with EBUSY; read-only admissions continue
// so the flush does not stop unrelated lookups and stats.
//
// Mutations executed entirely under Server.mu are already drained when the
// barrier is installed. The handful of paths which release Server.mu before
// their blocking core work (handle data operations and HTTP write plans)
// account for themselves with beginMutationLocked/endMutation, so the barrier
// can wait for those owners without holding the state lock.
func (s *Server) beginQuiesce(ctx context.Context) (func(), error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, syscall.ESHUTDOWN
	}
	if s.recoveryRequired {
		s.mu.Unlock()
		return nil, syscall.EBUSY
	}
	if s.quiescing {
		s.mu.Unlock()
		return nil, syscall.EBUSY
	}
	s.quiescing = true
	var drained chan struct{}
	if s.mutationOps > 0 {
		drained = make(chan struct{})
		s.quiesceDrained = drained
	}
	s.mu.Unlock()
	s.flushLeaseCleanup()
	if drained != nil {
		select {
		case <-drained:
		case <-ctx.Done():
			s.endQuiesce()
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	recovery := s.recoveryRequired
	s.mu.Unlock()
	if recovery {
		// The barrier prevented new create-with-lease ranges while an
		// already-admitted one could still fail indeterminately. Its
		// mutation pin ended only after installing the namespace poison.
		s.endQuiesce()
		return nil, syscall.EBUSY
	}
	return s.endQuiesce, nil
}

// endQuiesce releases the mutation barrier. It is idempotent enough for the
// deferred release and the canceled-wait rollback, which never overlap.
func (s *Server) endQuiesce() {
	s.mu.Lock()
	s.quiescing = false
	s.quiesceDrained = nil
	s.mu.Unlock()
}

// beginMutationLocked accounts for one mutation which will keep executing
// after Server.mu is released. Server.mu must be held; the matching endMutation
// must run when the operation finishes or fails.
func (s *Server) beginMutationLocked() error {
	if s.quiescing || s.recoveryRequired {
		return syscall.EBUSY
	}
	s.mutationOps++
	return nil
}

// admitSessionCloseLocked validates and accounts for one close attempt which
// keeps mutating after Server.mu is released (references may reap orphans).
// Server.mu must be held. It cannot be combined with a later barrier because
// both transitions happen under the same lock.
func (s *Server) admitSessionCloseLocked() error {
	if s.quiescing {
		return syscall.EBUSY
	}
	return s.beginMutationLocked()
}

func (s *Server) endMutation() {
	s.mu.Lock()
	s.mutationOps--
	if s.mutationOps == 0 {
		if drained := s.quiesceDrained; drained != nil {
			s.quiesceDrained = nil
			close(drained)
		}
	}
	s.mu.Unlock()
}

// syncSharedFiles flushes every shared data file while a filesystem-sync or
// quiesce barrier is active. Server.mu is only held to pin one inode and take
// its data-file mutex; the potentially blocking core Sync runs with f.mu held
// and s.mu released. A file retired by an already-admitted close before its
// turn is skipped, and the active barrier prevents a newly opened shared file
// from escaping the final filesystem sync.
func (s *Server) syncSharedFiles(ctx context.Context) error {
	type sharedSnapshot struct {
		inode uint64
		file  *sharedFile
	}
	s.mu.Lock()
	files := make([]sharedSnapshot, 0, len(s.files))
	for inode, f := range s.files {
		files = append(files, sharedSnapshot{inode: inode, file: f})
	}
	s.mu.Unlock()

	var tick *time.Ticker
	defer func() {
		if tick != nil {
			tick.Stop()
		}
	}()
	for _, entry := range files {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := lockContext(ctx, &s.mu); err != nil {
				return err
			}
			if s.closed {
				s.mu.Unlock()
				return syscall.ESHUTDOWN
			}
			if s.files[entry.inode] != entry.file {
				// An already-admitted close retired this inode, which closes
				// the data file under f.mu itself.
				s.mu.Unlock()
				break
			}
			if !entry.file.mu.TryLock() {
				s.mu.Unlock()
				if tick == nil {
					tick = time.NewTicker(time.Millisecond)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-tick.C:
				}
				continue
			}
			s.mu.Unlock()
			err := entry.file.file.Sync(ctx, true)
			entry.file.mu.Unlock()
			if err != nil {
				return err
			}
			break
		}
	}
	return nil
}

// blockedByQuiesce reports whether a generic state-path admission must fail
// while a capture, filesystem-sync or metadata-sync barrier is installed.
// Server.mu must be held. Object reads remain safe because they cannot change
// the captured or flushed file image. Metadata syncs run through their own
// barrier handler so two storage barriers cannot overlap.
func (s *Server) blockedByQuiesce(method string, readOnly bool) bool {
	if s.recoveryRequired {
		return true
	}
	if !s.quiescing {
		return false
	}
	switch method {
	case "block.geometry":
		return !readOnly
	}
	return true
}
