package files

import (
	"context"
	"errors"
	"io"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
)

func planHandleOperation(method string) bool {
	return method == "read.plan" || method == "write.plan"
}

// handlePlanOperation admits a transfer plan without holding the namespace
// state lock through data reads or credential signing. A read pins its shared
// file only while copying the response. The plan is published back into the
// state map under a short lock after all ownership checks are repeated.
func (s *Server) handlePlanOperation(ctx context.Context, p cluster.Principal, q request, method string) (any, error) {
	writing := method == "write.plan"

	var tick *time.Ticker
	defer func() {
		if tick != nil {
			tick.Stop()
		}
	}()

	var f *sharedFile
	var admittedEpoch *sessionEpoch
	var admittedWriteEpoch *writePlanEpoch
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
		if writing && (s.quiescing || s.recoveryRequired) {
			// Read plans only copy already-committed data; a new write plan
			// could mutate a file during capture.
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
		if writing && s.liveLease(h.file) {
			s.mu.Unlock()
			return failure(syscall.EAGAIN), nil
		}
		if q.Offset < 0 || q.Size < 0 || q.Size > int64(s.cfg.MaxIO) || q.Offset > int64(^uint64(0)>>1)-q.Size || writing && chunk.ValidateHash(q.Hash) != nil {
			s.mu.Unlock()
			return failure(syscall.EINVAL), nil
		}
		if len(s.plans) >= s.cfg.MaxPlans || s.pendingPlans.Load() >= int64(s.cfg.MaxPlans-len(s.plans)) {
			s.mu.Unlock()
			return failure(syscall.EAGAIN), nil
		}
		if method == "read.plan" {
			if f.mu.TryLock() {
				s.pendingPlans.Add(1)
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
			continue
		}
		admittedWriteEpoch = f.writeEpoch
		s.pendingPlans.Add(1)
		s.mu.Unlock()
		break
	}
	// Reserve one plan slot before dropping s.mu: concurrent read plans can
	// each allocate up to MaxIO, so pending signers must share the same bound as
	// published plans even though their core work runs outside the state lock.
	pending := true
	defer func() {
		if pending {
			s.pendingPlans.Add(-1)
		}
	}()

	var data []byte
	object := cluster.ObjectScope{ID: "", Size: q.Size, Hash: q.Hash}
	operation := "file.write"
	if method == "read.plan" {
		var n int
		var err error
		func() {
			defer f.mu.Unlock()
			data = make([]byte, int(q.Size))
			n, err = f.file.ReadAt(ctx, data, q.Offset)
		}()
		if err != nil && !errors.Is(err, io.EOF) {
			return failure(err), nil
		}
		data = data[:n]
		object.Size = int64(n)
		object.Hash = chunk.Hash(data)
		operation = "file.read"
	}

	id, err := cluster.NewSecret()
	if err != nil {
		return failure(err), nil
	}
	object.ID = id
	expires := time.Now().Add(s.cfg.PlanTTL)
	credentials, err := s.issue(ctx, p.AccessKeyID, cluster.Grant{NamespaceID: s.cfg.NamespaceID, TargetNodeID: s.cfg.NodeID, Operation: operation, VolumeID: s.cfg.FileSystem.VolumeID(), PlanID: id, Objects: []cluster.ObjectScope{object}, Expires: expires})
	if err != nil {
		return failure(err), nil
	}
	// Auth may shorten a grant to the originating identity's expiration.
	// The advertised plan and its reaper must never outlive the usable ticket.
	if credentials.Expiration.After(expires) {
		return failure(syscall.ESTALE), nil
	}
	expires = credentials.Expiration

	t := &transferPlan{file: f, writeEpoch: admittedWriteEpoch, offset: q.Offset, data: data, session: q.Session, handle: q.Handle}
	t.plan = plan{id, object, credentials, operation, s.cfg.NodeID, expires}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := lockContext(ctx, &s.mu); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now()
	if !now.Before(expires) {
		return failure(syscall.ESTALE), nil
	}
	if s.closed {
		return failure(syscall.ESHUTDOWN), nil
	}
	if writing && s.recoveryRequired {
		return failure(syscall.EBUSY), nil
	}
	if v, ok := s.sessions[q.Session]; !ok || v.principal != p.ID || v.closing || v.epoch != admittedEpoch {
		return failure(syscall.EBADF), nil
	}
	h, ok := s.handles[q.Handle]
	if !ok || h.principal != p.ID || h.session != q.Session || h.file != f {
		return failure(syscall.EBADF), nil
	}
	if len(s.plans) >= s.cfg.MaxPlans {
		return failure(syscall.EAGAIN), nil
	}
	if _, exists := s.plans[id]; exists {
		return failure(syscall.EAGAIN), nil
	}
	if writing && s.liveLease(f) {
		return failure(syscall.EAGAIN), nil
	}
	if writing && f.writeEpoch != admittedWriteEpoch {
		return failure(syscall.ESTALE), nil
	}
	// liveLease may release expired reservations and wait for storage locks.
	// Recheck after that work, immediately before the plan becomes visible.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if writing && s.recoveryRequired {
		return failure(syscall.EBUSY), nil
	}
	if !time.Now().Before(expires) {
		return failure(syscall.ESTALE), nil
	}
	s.touchSession(q.Session, p.ID)
	s.plans[id] = t
	s.pendingPlans.Add(-1)
	pending = false
	return reply{Plan: &t.plan}, nil
}
