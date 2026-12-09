package files

import (
	"context"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

// handleDirectPrepare reserves an object slot under the state lock, then owns
// its placement reservation privately while preparing and signing. It never
// takes f.mu: no DataFile operation is needed, and reacquiring s.mu with f.mu
// held would invert the remaining direct handlers' s.mu -> f.mu order.
func (s *Server) handleDirectPrepare(ctx context.Context, p cluster.Principal, q request) (any, error) {
	if err := lockContext(ctx, &s.mu); err != nil {
		return nil, err
	}
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.quiescing || s.recoveryRequired {
		s.mu.Unlock()
		return failure(syscall.EBUSY), nil
	}
	v, ok := s.sessions[q.Session]
	if !ok || v.closing {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	if v.principal != p.ID {
		s.mu.Unlock()
		return failure(syscall.EACCES), nil
	}
	h, ok := s.handles[q.Handle]
	if !ok || h.principal != p.ID || h.session != q.Session {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	if s.cfg.Store == nil {
		s.mu.Unlock()
		return failure(syscall.ENOSYS), nil
	}
	if _, ok := h.file.file.(externalFile); !ok {
		s.mu.Unlock()
		return failure(syscall.ENOSYS), nil
	}
	l := s.leases[q.Lease]
	if l == nil || l.handle != q.Handle || l.session != q.Session || l.file != h.file || !time.Now().Before(l.plan.Expires) {
		s.mu.Unlock()
		return failure(syscall.ESTALE), nil
	}
	if q.Descriptor == nil || len(l.objects)+l.pendingObjects >= 4096 {
		s.mu.Unlock()
		return failure(syscall.EINVAL), nil
	}
	ref, descriptor := q.Reference.ref(), *q.Descriptor
	if ref.Codec == chunk.CDCCodec || ref.Manifest != "" || ref.RawSize < 1 || ref.RawSize > int64(s.cfg.FileSystem.ChunkSize()) || ref.Hash != descriptor.RawHash || ref.RawSize != descriptor.RawSize || ref.StoredSize != descriptor.EncodedSize || ref.Codec != descriptor.Codec {
		s.mu.Unlock()
		return failure(syscall.EINVAL), nil
	}
	key, err := chunk.Key(ref.Hash)
	if err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	l.pendingObjects++
	epoch, file := v.epoch, h.file
	planID, expires := l.plan.ID, l.plan.Expires
	leaseEpoch, leaseFence, durable := l.plan.LeaseEpoch, l.plan.LeaseFence, l.durable
	s.touchSession(q.Session, p.ID)
	s.mu.Unlock()

	pending, installed := true, false
	var prepared *clusterstore.Prepared
	var deferredTargets []dataGrant
	var deferredGrants []cluster.Grant
	defer func() {
		// A dropped lease cannot see an unpublished reservation. This caller
		// alone releases it, outside s.mu, before letting Quiesce drain.
		if prepared != nil && !installed {
			s.cfg.Store.ReleasePrepared(*prepared)
		}
		if pending {
			s.mu.Lock()
			l.pendingObjects--
			s.mu.Unlock()
		}
		s.endMutation()
	}()
	pr, err := s.cfg.Store.Prepare(ctx, key, descriptor)
	if err != nil {
		return failure(err), nil
	}
	prepared = &pr
	id, err := cluster.NewSecret()
	if err != nil {
		return failure(err), nil
	}
	ref = pr.Record.Reference()
	out := directObject{ID: id, Ref: toWire(ref), Existing: pr.Existing}
	if !pr.Existing {
		grantExpires := expires
		if pr.Expires.Before(grantExpires) {
			grantExpires = pr.Expires
		}
		if q.batchDeferredGrants != nil && s.cfg.IssueBatchAtGeneration != nil {
			deferredTargets, deferredGrants, err = s.buildGrants(pr.Record, clusterdata.Write, planID, pr.UploadID, pr.AttemptID, grantExpires)
			if err != nil {
				return failure(err), nil
			}
		} else {
			out.Grants, err = s.grants(ctx, p, pr.Record, clusterdata.Write, planID, pr.UploadID, pr.AttemptID, grantExpires)
			if err != nil {
				return failure(err), nil
			}
		}
	}
	if err := lockContext(ctx, &s.mu); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed {
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.recoveryRequired {
		return failure(syscall.EBUSY), nil
	}
	current, ok := s.sessions[q.Session]
	if !ok || current.principal != p.ID || current.closing || current.epoch != epoch {
		return failure(syscall.EBADF), nil
	}
	h, ok = s.handles[q.Handle]
	if !ok || h.principal != p.ID || h.session != q.Session || h.file != file {
		return failure(syscall.EBADF), nil
	}
	if s.leases[q.Lease] != l || l.file != file || l.handle != q.Handle || l.session != q.Session ||
		l.durable != durable || l.plan.ID != planID || l.plan.LeaseEpoch != leaseEpoch || l.plan.LeaseFence != leaseFence || !l.plan.Expires.Equal(expires) {
		return failure(syscall.ESTALE), nil
	}
	now := time.Now()
	if !now.Before(expires) || !now.Before(pr.Expires) {
		return failure(syscall.ESTALE), nil
	}
	if len(l.objects) >= 4096 {
		return failure(syscall.EINVAL), nil
	}
	if _, exists := l.objects[id]; exists {
		return failure(syscall.EAGAIN), nil
	}
	// An already-admitted mutation may finish while quiescing: the barrier
	// waits for this publication or its cleanup before it starts its flush.
	s.touchSession(q.Session, p.ID)
	l.objects[id] = &preparedObject{prepared: pr, ref: ref, published: pr.Existing}
	l.pendingObjects--
	pending, installed = false, true
	if len(deferredGrants) != 0 {
		if err := q.batchDeferredGrants.add(&out, deferredTargets, deferredGrants); err != nil {
			return failure(err), nil
		}
	}
	return reply{Object: &out}, nil
}
