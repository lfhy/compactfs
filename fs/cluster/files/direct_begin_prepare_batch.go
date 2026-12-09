package files

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
)

const maxDirectBeginPrepareBatch = 8

// prepareVolumePrime is the test seam for the cold-slot capacity prime. It is
// always the real Store call in production; tests may replace it to measure the
// exact scalar allocation path or to inject a definite/indeterminate failure.
var prepareVolumePrime = func(ctx context.Context, store *clusterstore.Store, requests []clusterstore.PrepareVolumeRequest) error {
	return store.PrimePrepareVolumes(ctx, requests)
}

// handleDirectBeginPrepareBatch is a bounded transport fusion of the existing
// per-file begin/prepare handler. It does not merge leases, placement, native
// writes or Authority commands: each item still takes the exact scalar
// admission and owns its returned plan independently. A known partial result
// is therefore reported item-by-item; an RPC/serialization error remains
// indeterminate and is never replayed by the client.
func (s *Server) handleDirectBeginPrepareBatch(ctx context.Context, p cluster.Principal, q request) (any, error) {
	items := q.BatchBeginPrepare
	if !s.beginPrepareBatchEnabled() {
		return directBeginPrepareBatchFailure(items, beginPrepareFallback), nil
	}
	if len(items) < 1 || len(items) > maxDirectBeginPrepareBatch {
		return directBeginPrepareBatchFailure(items, "rejected"), nil
	}
	if err := s.validateDirectBeginPrepareBatchRequest(p, q.Session, items); err != nil {
		return directBeginPrepareBatchFailure(items, "rejected", err), nil
	}
	// Reserve the whole batch against MaxPlans before the first item can take a
	// plan. The reservation makes admission all-or-nothing: a concurrent scalar
	// writer or another batch sees the slots as used, while this batch's own
	// per-item check subtracts its remaining reservation instead of waiting for
	// slots it already owns. Waiting is bounded by the request context, and an
	// expired wait returns the same definite EAGAIN refusal as before.
	if err := s.reserveDirectBeginPrepareBatchSlots(ctx, len(items)); err != nil {
		return directBeginPrepareBatchFailure(items, "rejected", err), nil
	}
	remaining := len(items)
	defer func() { s.releaseDirectBeginPrepareBatchSlots(remaining) }()

	// A cold namespace has no active volume in most of its hash slots, so the
	// scalar prepares below would each commit their own volume allocation as a
	// separate Authority transaction. Prime every distinct slot's capacity in
	// one ordered placement range first. This is best effort: unsupported
	// geometry falls back to the exact scalar allocation path, and the prime
	// carries no descriptor, upload, plan, lease or ownership state.
	if len(items) > 1 && s.cfg.Store != nil {
		requests := make([]clusterstore.PrepareVolumeRequest, len(items))
		for index, item := range items {
			key, err := chunk.Key(item.Reference.ref().Hash)
			if err != nil {
				return directBeginPrepareBatchFailure(items, "rejected", err), nil
			}
			requests[index] = clusterstore.PrepareVolumeRequest{Key: key, Descriptor: *item.Descriptor}
		}
		if err := prepareVolumePrime(ctx, s.cfg.Store, requests); err != nil && !errors.Is(err, clusterstore.ErrPrimeUnsupported) {
			return nil, err
		}
	}

	answer := directBeginPrepareBatchReply{Items: make([]directBeginPrepareBatchItemReply, len(items))}
	preparedIDs := make([]string, 0, len(items))
	// A generation-bound issuer proves its fresh view once for this bounded
	// batch. Individual items still prepare and install independently; only
	// credential signing is deferred until every item has reached its exact
	// prepared state.
	var deferred *directDeferredGrants
	if s.cfg.IssueBatchAtGeneration != nil {
		deferred = &directDeferredGrants{}
	}
	for index, item := range items {
		result, err := s.handleDirectBeginPrepare(ctx, p, request{
			Session:             q.Session,
			Handle:              item.Handle,
			Offset:              0,
			Size:                item.Size,
			GrantFormat:         item.GrantFormat,
			Descriptor:          item.Descriptor,
			Reference:           item.Reference,
			batchReservedSlots:  remaining,
			batchDeferredGrants: deferred,
		})
		remaining--
		s.releaseDirectBeginPrepareBatchSlots(1)
		if err != nil {
			// A previous item may already own a returned plan. Returning an RPC
			// error keeps the whole response unknown; callers must not replay it.
			// Drop those plans here as well, so a canceled or failed later item
			// cannot leave an earlier lease waiting for expiry.
			s.dropDirectBeginPrepareBatchPlans(preparedIDs)
			return nil, err
		}
		r, ok := result.(reply)
		if !ok {
			s.dropDirectBeginPrepareBatchPlans(preparedIDs)
			preparedIDs = nil
			return nil, errors.New("direct begin/prepare batch returned an invalid item")
		}
		answer.Items[index] = directBeginPrepareBatchItemReply{
			Direct:  r.Direct,
			Object:  r.Object,
			Errno:   r.Errno,
			Message: r.Message,
		}
		switch {
		case r.BeginPrepareStatus == beginPreparePrepared && r.Errno == 0 && r.Direct != nil && r.Object != nil:
			answer.Items[index].Status = beginPreparePrepared
			preparedIDs = append(preparedIDs, r.Direct.ID)
		case r.BeginPrepareStatus == beginPrepareFallback && r.Errno == 0 && r.Direct == nil && r.Object == nil:
			answer.Items[index].Status = beginPrepareFallback
			answer.Items[index].Direct = nil
			answer.Items[index].Object = nil
		case r.BeginPrepareStatus == beginPrepareBusy && r.Errno == 0 && r.Direct == nil && r.Object == nil:
			answer.Items[index].Status = beginPrepareBusy
			answer.Items[index].Direct = nil
			answer.Items[index].Object = nil
		default:
			// A deterministic item-level refusal still makes a mixed batch
			// unusable: the client cannot safely continue with a subset of
			// prepared plans. Release every earlier plan before exposing the
			// reply so a malformed, rejected or partial response cannot leave
			// leases waiting for expiry.
			s.dropDirectBeginPrepareBatchPlans(preparedIDs)
			preparedIDs = nil
			answer.Items[index].Status = "rejected"
			answer.Items[index].Direct = nil
			answer.Items[index].Object = nil
		}
		if answer.Items[index].Status == beginPrepareFallback || answer.Items[index].Status == beginPrepareBusy {
			// Fallback/busy is only safe for an all-fallback batch. If an
			// earlier item prepared, clean that plan before returning the
			// deterministic per-item statuses.
			s.dropDirectBeginPrepareBatchPlans(preparedIDs)
			preparedIDs = nil
		}
	}
	if deferred != nil && len(preparedIDs) == len(items) {
		if err := s.issueDeferredGrants(ctx, p, deferred); err != nil {
			s.dropDirectBeginPrepareBatchPlans(preparedIDs)
			return nil, err
		}
	}
	return answer, nil
}

// reserveDirectBeginPrepareBatchSlots waits until the plan budget can admit
// need slots and then reserves all of them. The wait never holds Server.mu, is
// bounded by ctx, and observes shutdown. An expired wait returns EAGAIN so the
// caller still fails closed with a definite refusal rather than an
// indeterminate RPC error.
func (s *Server) reserveDirectBeginPrepareBatchSlots(ctx context.Context, need int) error {
	if need < 1 {
		return syscall.EINVAL
	}
	delay := 250 * time.Microsecond
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return syscall.ESHUTDOWN
		}
		if s.quiescing || s.recoveryRequired {
			s.mu.Unlock()
			return syscall.EBUSY
		}
		if len(s.leases)+s.pendingBegins+s.pendingBatchSlots+need <= s.cfg.MaxPlans {
			s.pendingBatchSlots += need
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return syscall.EAGAIN
		case <-time.After(delay):
		}
		if delay < 5*time.Millisecond {
			delay *= 2
		}
	}
}

// releaseDirectBeginPrepareBatchSlots returns reserved-but-unused batch
// admission. It is safe to call with zero and is the only place a batch
// reservation is returned, so the budget cannot drift.
func (s *Server) releaseDirectBeginPrepareBatchSlots(slots int) {
	if slots <= 0 {
		return
	}
	s.mu.Lock()
	s.pendingBatchSlots -= slots
	if s.pendingBatchSlots < 0 {
		s.pendingBatchSlots = 0
	}
	s.mu.Unlock()
}

func (s *Server) dropDirectBeginPrepareBatchPlans(ids []string) {
	if len(ids) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		s.dropLease(id)
	}
}

func directBeginPrepareBatchFailure(items []directBeginPrepareBatchItem, status string, errs ...error) directBeginPrepareBatchReply {
	message := ""
	errno := syscall.Errno(0)
	if len(errs) > 0 && errs[0] != nil {
		message = errs[0].Error()
		errno = core.Errno(errs[0])
	}
	if status == "rejected" && errno == 0 {
		errno = syscall.EINVAL
	}
	answer := directBeginPrepareBatchReply{Items: make([]directBeginPrepareBatchItemReply, len(items))}
	for index := range answer.Items {
		answer.Items[index] = directBeginPrepareBatchItemReply{Status: status, Errno: uint32(errno), Message: message}
	}
	return answer
}

// validateDirectBeginPrepareBatchRequest rejects every semantic request error
// before the first item can acquire a lease or reserve a placement object.
func (s *Server) validateDirectBeginPrepareBatchRequest(p cluster.Principal, session string, items []directBeginPrepareBatchItem) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return syscall.ESHUTDOWN
	}
	v, ok := s.sessions[session]
	if !ok || v.closing {
		return syscall.EBADF
	}
	if v.principal != p.ID {
		return syscall.EACCES
	}
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		if item.Handle == "" || len(item.Handle) > 128 {
			return syscall.EINVAL
		}
		if _, duplicate := seen[item.Handle]; duplicate {
			return syscall.EINVAL
		}
		seen[item.Handle] = struct{}{}
		h, ok := s.handles[item.Handle]
		if !ok || h.principal != p.ID || h.session != session {
			return syscall.EBADF
		}
		if item.GrantFormat != directGrantFormat || item.Size < 1 || item.Size > int64(min(s.cfg.MaxIO, s.cfg.FileSystem.ChunkSize())) || item.Descriptor == nil {
			return syscall.EINVAL
		}
		ref := item.Reference.ref()
		if ref.Codec != "raw" || ref.Manifest != "" || ref.RawSize != item.Size || ref.StoredSize != item.Size ||
			item.Descriptor.NamespaceID != s.cfg.NamespaceID || item.Descriptor.RawHash != ref.Hash || item.Descriptor.RawSize != item.Size ||
			item.Descriptor.Codec != "raw" || item.Descriptor.EncodedSize != item.Size || item.Descriptor.Validate(int64(s.cfg.FileSystem.ChunkSize())) != nil {
			return syscall.EINVAL
		}
		if _, err := chunk.Key(ref.Hash); err != nil {
			return err
		}
	}
	return nil
}
