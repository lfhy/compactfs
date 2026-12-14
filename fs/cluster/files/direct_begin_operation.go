package files

import (
	"context"
	"math"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// directBeginOwner is a bounded, non-expiring local inode reservation. It is
// not a distributed lease: the durable manager and final metadata admission
// remain authoritative. Only the request that installs it may remove it.
type directBeginOwner struct{ done chan struct{} }

// handleDirectBegin holds f.mu only while draining/capturing the immutable
// snapshot. The reservation keeps local writers out while durable Acquire and
// grant construction run outside both locks. It also lets close win during
// that work; final publication must validate the exact original owners again.
func (s *Server) handleDirectBegin(ctx context.Context, p cluster.Principal, q request) (any, error) {
	return s.directBegin(ctx, p, q, nil)
}

func (s *Server) directBegin(ctx context.Context, p cluster.Principal, q request, combined *directBeginPrepareState) (any, error) {
	if s.asyncCompactionEnabled() {
		ctx = core.WithExternalLogicalVersion(ctx)
	}
	var f *sharedFile
	var epoch *sessionEpoch
	var writeEpoch *writePlanEpoch
	var inode uint64
	var owner *directBeginOwner
	var durable *writerlease.Record
	cleanupSlot := false
	var createLease, releasedCreateLease *createWriteLease
	installed := false
	var tick *time.Ticker
	defer func() {
		if tick != nil {
			tick.Stop()
		}
		if owner == nil {
			return
		}
		// No file mutex is held here, including on canceled final lock waits.
		// RPC shutdown joins this owner before sealing the cleanup queue or
		// starting the releaseWG waiter, so late Acquire results remain owned.
		s.mu.Lock()
		if !installed {
			if durable != nil {
				s.releaseDurableLease(*durable, cleanupSlot)
			} else if cleanupSlot {
				<-s.cleanupSlots
			}
		}
		if f.pendingBegin == owner {
			f.pendingBegin = nil
			s.pendingBegins--
			close(owner.done)
		}
		s.mu.Unlock()
		// Cleanup ownership has transferred to the existing best-effort
		// worker. This pin does not promise durable Release has completed.
		s.endMutation()
	}()

	cs := int64(s.cfg.FileSystem.ChunkSize())
	for {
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
		if !ok || h.principal != p.ID || h.session != q.Session || epoch != nil && (v.epoch != epoch || h.file != f) {
			s.mu.Unlock()
			return failure(syscall.EBADF), nil
		}
		if epoch == nil {
			f, epoch = h.file, v.epoch
		}
		s.touchSession(q.Session, p.ID)
		if s.cfg.Store == nil {
			s.mu.Unlock()
			return failure(syscall.ENOSYS), nil
		}
		ef, ok := f.file.(externalFile)
		if !ok {
			s.mu.Unlock()
			return failure(syscall.ENOSYS), nil
		}
		if q.Size < 1 || q.Size > int64(s.cfg.MaxIO) || q.Offset < 0 || q.Offset > math.MaxInt64-q.Size || q.Size > cs-q.Offset%cs || q.Offset/cs > int64(math.MaxInt) {
			s.mu.Unlock()
			return failure(syscall.EINVAL), nil
		}
		used := len(s.leases) + s.pendingBegins + s.pendingBatchSlots - q.batchReservedSlots
		if s.conflictingLease(f, int(q.Offset/cs)) || used >= s.cfg.MaxPlans {
			s.mu.Unlock()
			if combined != nil {
				return reply{BeginPrepareStatus: beginPrepareBusy}, nil
			}
			return failure(syscall.EAGAIN), nil
		}
		if !f.mu.TryLock() {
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
		// The quiesce check above and this admission share s.mu.
		if err := s.beginMutationLocked(); err != nil {
			f.mu.Unlock()
			s.mu.Unlock()
			return failure(err), nil
		}
		owner = &directBeginOwner{done: make(chan struct{})}
		f.pendingBegin = owner
		s.pendingBegins++
		e, version, err := func() (meta.Entry, string, error) {
			stateLocked := true
			defer func() {
				if stateLocked {
					s.mu.Unlock()
				}
			}()
			defer f.mu.Unlock()
			writeEpoch, inode = f.writeEpoch, f.file.Inode()
			s.mu.Unlock()
			stateLocked = false
			return directExternalSnapshot(ctx, ef)
		}()
		if err != nil {
			return failure(err), nil
		}
		end := q.Offset + q.Size
		window := end <= e.Size
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		err = s.validateDirectBeginLocked(p, q, f, inode, epoch, writeEpoch, owner)
		fallback := err == nil && combined != nil && !directBeginPrepareWindowEligible(q, e, cs)
		if fallback {
			s.mu.Unlock()
			// The authoritative image needs a preimage. No Acquire or placement
			// call has run; the caller may safely use the original two RPCs.
			return reply{BeginPrepareStatus: beginPrepareFallback}, nil
		}
		if err == nil && !window && s.activeConflictingLease(f, -1) {
			if combined != nil {
				s.mu.Unlock()
				return reply{BeginPrepareStatus: beginPrepareBusy}, nil
			}
			err = syscall.EAGAIN
		}
		if err == nil {
			// A create-with-lease reservation already holds the cleanup permit
			// for this exact first write. Taking another one here would require
			// MaxPlans+1 live permits when the plan budget is fully occupied.
			// Only an exact, permit-bearing reservation can lend its own; any
			// other request needs a fresh permit before the ordinary Acquire.
			reuseCreatePermit := false
			if f.createLease != nil && f.createLease.cleanupSlot {
				exact, _ := createLeaseMatch(f, q, cs)
				reuseCreatePermit = exact
			}
			if !reuseCreatePermit && s.cfg.Leases != nil && s.cleanupSlots != nil {
				select {
				case s.cleanupSlots <- struct{}{}:
					cleanupSlot = true
				default:
					s.flushLeaseCleanup()
					s.mu.Unlock()
					if combined != nil {
						return reply{BeginPrepareStatus: beginPrepareBusy}, nil
					}
					return failure(syscall.EAGAIN), nil
				}
			}
			// Take only after every request-level rejection. A released mismatch
			// is drained outside Server.mu before the ordinary Acquire begins.
			createLease, releasedCreateLease = s.takeCreateLeaseLocked(f, q, cs)
		}
		s.mu.Unlock()
		if releasedCreateLease != nil {
			if err := s.releaseCreateLeaseMismatch(releasedCreateLease); err != nil {
				return failure(err), nil
			}
		}
		if err != nil {
			return failure(err), nil
		}
		id := ""
		if createLease != nil {
			record := createLease.record
			id, durable = record.ID, &record
			// Carry the reservation's own cleanup permit; no second permit was
			// taken for this branch.
			if createLease.cleanupSlot {
				cleanupSlot = true
			}
		} else {
			id, err = cluster.NewSecret()
			if err != nil {
				return failure(err), nil
			}
		}
		if createLease == nil && s.cfg.Leases != nil {
			record, err := s.acquireDirectLease(ctx, writerlease.Request{ID: id, NamespaceID: s.cfg.NamespaceID, FileID: inode, WriterID: p.ID, SessionID: q.Session, HandleID: q.Handle, Start: q.Offset, End: end, Exclusive: !window, TTL: s.writerLeaseTTL()})
			if err != nil {
				if s.leaseTurnover != nil && record.ID != "" {
					durable = &record
				}
				return failure(s.leaseError(err)), nil
			}
			durable = &record
		}
		// makeDirectPlan consumes only the captured immutable metadata; it
		// deliberately receives no DataFile that close may already have retired.
		var dp directPlan
		dp, err = s.makeDirectPlanWithVersion(ctx, p, q, nil, e, version, true)
		if err != nil {
			return failure(err), nil
		}
		if durable != nil {
			applyWriterLease(&dp, *durable)
		}
		dp.ID = id
		for {
			if err := lockContext(ctx, &s.mu); err != nil {
				return nil, err
			}
			err := s.validateDirectBeginLocked(p, q, f, inode, epoch, writeEpoch, owner)
			if err == nil && !time.Now().Before(dp.Expires) {
				err = syscall.ESTALE
			}
			if err == nil && s.leases[id] != nil {
				err = syscall.EAGAIN
			}
			if err != nil {
				s.mu.Unlock()
				return failure(err), nil
			}
			if !f.mu.TryLock() {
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
			if err := ctx.Err(); err != nil {
				f.mu.Unlock()
				s.mu.Unlock()
				return nil, err
			}
			if !time.Now().Before(dp.Expires) {
				f.mu.Unlock()
				s.mu.Unlock()
				return failure(syscall.ESTALE), nil
			}
			// No native I/O or fresh snapshot under the state lock. Local
			// admission/HTTP writes see this same atomic ownership transition;
			// cross-node changes remain subject to the original metadata CAS
			// and durable lease admission at commit.
			lease := &writeLease{plan: dp, file: f, session: q.Session, handle: q.Handle, end: end, window: window, objects: map[string]*preparedObject{}, durable: durable, cleanupSlot: cleanupSlot, createFirst: createLease != nil}
			s.leases[id] = lease
			if combined != nil {
				combined.lease = lease
			}
			f.writeEpoch = &writePlanEpoch{}
			f.pendingBegin = nil
			s.pendingBegins--
			close(owner.done)
			installed = true
			f.mu.Unlock()
			s.mu.Unlock()
			return reply{Direct: &dp}, nil
		}
	}
}

// directBeginPrepareWindowEligible is deliberately conservative. A fused
// begin/prepare may skip the old-window read only for a complete fixed chunk
// at an aligned offset. The first chunk keeps the historical partial-write
// exception when the request covers the current EOF; all other partial or
// unaligned requests fall back before durable lease acquisition.
func directBeginPrepareWindowEligible(q request, e meta.Entry, cs int64) bool {
	if cs < 1 || q.Offset < 0 || q.Offset%cs != 0 || q.Size < 1 || q.Size > cs || e.Size < 0 {
		return false
	}
	if q.Offset != 0 && q.Size != cs {
		return false
	}
	return q.Size == cs || e.Size <= q.Size
}

// The admitted operation may finish while quiescing: its mutation pin keeps
// the barrier waiting. It cannot finish after any original owner was revoked.
func (s *Server) validateDirectBeginLocked(p cluster.Principal, q request, f *sharedFile, inode uint64, epoch *sessionEpoch, writeEpoch *writePlanEpoch, owner *directBeginOwner) error {
	if s.closed {
		return syscall.ESHUTDOWN
	}
	if s.recoveryRequired {
		// An indeterminate namespace create can have admitted before the
		// sticky barrier was installed. Do not turn that request into a new
		// durable lease/grant after the namespace has failed closed.
		return syscall.EBUSY
	}
	v, ok := s.sessions[q.Session]
	if !ok || v.closing || v.epoch != epoch {
		return syscall.EBADF
	}
	if v.principal != p.ID {
		return syscall.EACCES
	}
	h, ok := s.handles[q.Handle]
	if !ok || h.principal != p.ID || h.session != q.Session || h.file != f {
		return syscall.EBADF
	}
	if s.files[inode] != f || f.retiring || f.pendingBegin != owner || f.writeEpoch != writeEpoch {
		return syscall.ESTALE
	}
	return nil
}
