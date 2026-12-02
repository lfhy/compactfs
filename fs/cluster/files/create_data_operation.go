package files

import (
	"context"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

func createDataOperation(method string) bool { return method == "create_data" }

// handleCreateData admits one new file handle on a short state lock, performs
// the namespace transaction and core data-file creation outside Server.mu, and
// publishes the shared file under a final short lock. The core call takes
// metadata and topology gates which unrelated namespace work must not wait
// behind.
//
// pendingHandles reserves the handle budget while the core call is in flight.
// The final publication rechecks the session epoch and closing state so a
// session close cannot complete its snapshot and then be followed by a handle
// from this operation. If the namespace create was already linearized but the
// handle cannot be published, the created entry remains and the unpublished
// DataFile is closed with an independent cleanup context.
func (s *Server) handleCreateData(ctx context.Context, p cluster.Principal, q request) (any, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("create_data", q.ReadOnly) {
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
	// Allocate the handle identity before the core makes the entry visible. A
	// random-source failure must not strand a pending handle reservation.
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
	s.mu.Unlock()

	data, err := s.cfg.FileSystem.CreateData(ctx, q.Parent, q.Name, q.Size)
	if err != nil {
		return failure(err), nil
	}
	if data == nil || data.Inode() == 0 {
		cleanupOpenedData(ctx, data)
		return failure(syscall.EINVAL), nil
	}
	owned := true
	defer func() {
		if owned {
			cleanupOpenedData(ctx, data)
		}
	}()
	inode := data.Inode()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// A concurrent open can publish this newly visible inode while the create
	// is still waiting for its final state lock. Join that shared file instead
	// of installing a second DataFile for the same core handle. Retiring
	// entries are given the same bounded retry as open.
	tried := make(map[uint64]struct{})
	for {
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		if refusal := s.dataHandleAdmissionRefusalLocked(p, q, epoch); refusal != 0 {
			s.mu.Unlock()
			return failure(refusal), nil
		}
		f := s.files[inode]
		if f != nil && f.retiring {
			s.mu.Unlock()
			if err := waitOpenRetry(ctx); err != nil {
				return nil, err
			}
			continue
		}
		if f == nil && len(s.files)+s.pendingFiles >= s.cfg.MaxHandles {
			s.mu.Unlock()
			if err := s.evictIdleOpenFile(ctx, tried); err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if err == syscall.EMFILE {
					return failure(err), nil
				}
				// A failed victim remains cached for a later retry; try another.
			}
			continue
		}

		s.pendingHandles--
		pending = false
		if f == nil {
			f = &sharedFile{file: data}
			s.files[inode] = f
			owned = false
		}
		s.handles[id] = remoteHandle{file: f, principal: p.ID, session: q.Session}
		f.refs++
		s.mu.Unlock()
		if owned {
			// The concurrently published shared file owns its own DataFile.
			// Close this duplicate without an expired request deadline.
			owned = false
			cleanupOpenedData(ctx, data)
		}
		return reply{Handle: id, Entry: meta.Entry{Inode: inode}}, nil
	}
}
