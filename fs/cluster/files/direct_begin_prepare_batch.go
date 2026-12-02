package files

import (
	"context"
	"errors"
	"syscall"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
)

const maxDirectBeginPrepareBatch = 8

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

	answer := directBeginPrepareBatchReply{Items: make([]directBeginPrepareBatchItemReply, len(items))}
	preparedIDs := make([]string, 0, len(items))
	for index, item := range items {
		result, err := s.handleDirectBeginPrepare(ctx, p, request{
			Session:     q.Session,
			Handle:      item.Handle,
			Offset:      0,
			Size:        item.Size,
			GrantFormat: item.GrantFormat,
			Descriptor:  item.Descriptor,
			Reference:   item.Reference,
		})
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
	return answer, nil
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
	if len(s.leases)+s.pendingBegins+len(items) > s.cfg.MaxPlans {
		return syscall.EAGAIN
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
