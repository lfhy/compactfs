package files

import (
	"context"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

// handleSetattr applies attributes to a cached shared file without holding
// Server.mu across the core call. Session admission and the lease check happen
// under the state lock; f.mu is then pinned while s.mu is released, preserving
// the existing s.mu -> f.mu order against remove, rename and close. Inodes
// without a shared file retain the original state-path serialization.
func (s *Server) handleSetattr(ctx context.Context, p cluster.Principal, q request) (any, error) {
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
		if s.quiescing {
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
		if admittedEpoch != nil && current.epoch != admittedEpoch {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if admittedEpoch == nil {
			admittedEpoch = current.epoch
		}

		fs := s.cfg.FileSystem
		f = s.files[q.Inode]
		if f == nil {
			// Preserve the previous ordering against namespace removal when
			// there is no per-inode data file to pin.
			e, err := fs.SetAttr(ctx, q.Inode, q.Attr)
			s.mu.Unlock()
			r := failure(err)
			r.Entry = stripEntry(e)
			return r, nil
		}
		if s.liveLease(f) {
			s.mu.Unlock()
			return failure(syscall.EAGAIN), nil
		}
		if f.mu.TryLock() {
			// A later capture must wait for this shared-file mutation. The
			// transition is made while both gates are still held.
			if err := s.beginMutationLocked(); err != nil {
				f.mu.Unlock()
				s.mu.Unlock()
				return failure(err), nil
			}
			counted = true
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
	e, err := f.file.SetAttr(ctx, q.Attr)
	r := failure(err)
	r.Entry = stripEntry(e)
	return r, nil
}
