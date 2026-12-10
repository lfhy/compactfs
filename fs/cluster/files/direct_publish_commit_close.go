package files

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
)

const (
	wholeFileDurableClosed                = "durable_closed"
	wholeFileMappingCommittedClosePending = "mapping_committed_close_pending"
	wholeFileRejected                     = "rejected"
	wholeFileOutcomeUnknown               = "unknown"
)

// wholeFileCloseEnabled advertises the optional final request only when every
// prerequisite is available on this server. The exact lease provenance and all
// durable admission checks are still evaluated per request.
func (s *Server) wholeFileCloseEnabled() bool {
	if s == nil || s.cfg.Store == nil || !s.cfg.Store.SupportsPublishBatch() || !s.createWithLeaseEnabled() {
		return false
	}
	direct, ok := s.cfg.FileSystem.(interface{ PreparedExternalDirectSupported() bool })
	return ok && direct.PreparedExternalDirectSupported()
}

// wholeFileCloseObject validates the exact first-window lease/object identity.
// It reads only request-local state and configuration; the caller owns the
// session/file admission and must keep the lease/file pair stable while the
// returned object is used.
func (s *Server) wholeFileCloseObject(file externalFile, f *sharedFile, l *writeLease, q request) (*preparedObject, error) {
	if !s.wholeFileCloseEnabled() || f == nil || l == nil {
		return nil, syscall.ENOSYS
	}
	if _, ok := file.(preparedDirectFile); !ok {
		return nil, core.ErrPreparedExternalUnsupported
	}
	if !l.createFirst || l.append || !l.window || l.plan.Index != 0 || l.end != l.plan.Size ||
		l.plan.Ref.ref() != (chunk.Ref{}) || len(q.References) != 0 || q.Reference.ref() != (chunk.Ref{}) ||
		len(l.objects) != 1 || l.pendingObjects != 0 || l.durable == nil {
		return nil, syscall.ESTALE
	}
	obj := l.objects[q.ObjectID]
	if obj == nil || q.ObjectID == "" {
		return nil, syscall.EINVAL
	}
	descriptor := obj.prepared.Record.Descriptor
	if descriptor.Codec != "raw" || descriptor.NamespaceID != s.cfg.NamespaceID ||
		descriptor.RawSize != l.plan.Size || descriptor.RawSize != l.end ||
		descriptor.Validate(int64(s.cfg.FileSystem.ChunkSize())) != nil {
		return nil, syscall.EINVAL
	}
	if obj.prepared.Existing {
		if !obj.published || obj.ref != obj.prepared.Record.Reference() || len(q.Receipts) != 0 {
			return nil, syscall.EINVAL
		}
	} else if obj.published || len(q.Receipts) != clusterstore.Replicas {
		// replicas is the placement RF3 constant used by the original final
		// publication. Importing it directly keeps the wire contract explicit.
		return nil, syscall.EINVAL
	}
	return obj, nil
}

// publishWholeFileCloseObject performs the external durable publication for an
// already validated exact lease/object. It does not mutate Server maps or take
// a core close; callers decide when that bookkeeping is legal. The file mutex
// and the session/file ownership used by the caller keep obj and l private.
func (s *Server) publishWholeFileCloseObject(ctx context.Context, file externalFile, l *writeLease, q request, obj *preparedObject) (*directObject, bool, error) {
	if obj.prepared.Existing {
		if err := s.commitDirect(ctx, file, l, []wireRef{toWire(obj.ref)}); err != nil {
			// The core commit can publish the namespace mapping and then fail
			// its metadata Sync barrier. A plain error therefore cannot prove
			// that this canonical-hit branch was rejected.
			return nil, false, s.leaseError(err)
		}
		return &directObject{ID: q.ObjectID, Ref: toWire(obj.ref), Existing: true}, false, nil
	}
	// The whole-file capability is advertised only when the placement store
	// supports the combined range. Call the proof lane only for this exact
	// new-object final request; ordinary direct.publish_commit retains the
	// existing helper and its full post-Publish durability path.
	record, fusedRelease, err := s.publishCommitCombinedWithProof(ctx, file, l, q, obj)
	if err != nil {
		return nil, false, s.leaseError(err)
	}
	obj.ref = record.Reference()
	obj.published = true
	return &directObject{ID: q.ObjectID, Ref: toWire(obj.ref), Existing: true}, fusedRelease, nil
}

// publishCommitCloseDirect retains the legacy locked entry point used by
// directHandle and its tests. The helpers above make validation, durable
// publication and close bookkeeping explicit without changing the current
// Server.mu -> file.mu admission or recovery semantics.
func (s *Server) publishCommitCloseDirect(ctx context.Context, p cluster.Principal, file externalFile, f *sharedFile, l *writeLease, q request) (result reply) {
	publicationStarted := false
	defer func() {
		if recovered := recover(); recovered != nil {
			// A panic after the ordered range starts cannot prove that its native
			// namespace command is absent. Stop later Files mutations until a
			// restart reconstructs the native RAM image; never turn the panic into
			// durable_closed or replay it.
			if publicationStarted {
				s.enterCreateLeaseRecoveryLocked()
				result = wholeFileFailure(wholeFileOutcomeUnknown, nil, errors.Join(clustermeta.ErrIndeterminate, fmt.Errorf("whole-file final panic: %v", recovered)))
			} else {
				result = wholeFileFailure(wholeFileRejected, nil, fmt.Errorf("whole-file final panic before publication: %v", recovered))
			}
		}
	}()
	obj, err := s.wholeFileCloseObject(file, f, l, q)
	if err != nil {
		return wholeFileFailure(wholeFileRejected, nil, err)
	}
	if err := ctx.Err(); err != nil {
		return wholeFileFailure(wholeFileRejected, nil, err)
	}
	publicationStarted = true
	object, fusedRelease, err := s.publishWholeFileCloseObject(ctx, file, l, q, obj)
	if err != nil {
		status := wholeFileRejected
		if errors.Is(err, clustermeta.ErrIndeterminate) {
			s.enterCreateLeaseRecoveryLocked()
		}
		if obj.prepared.Existing || errors.Is(err, clustermeta.ErrIndeterminate) {
			status = wholeFileOutcomeUnknown
		}
		return wholeFileFailure(status, nil, err)
	}
	if object == nil || object.ID != q.ObjectID || !object.Existing {
		return wholeFileFailure(wholeFileMappingCommittedClosePending, object, errors.New("whole-file publication returned an invalid canonical object"))
	}
	if fusedRelease {
		s.dropLeaseCommitted(q.Lease)
	} else {
		s.dropLease(q.Lease)
	}
	if err := s.closeHandleLocked(ctx, q, f, "file.close"); err != nil {
		// The mapping is already durable. Do not report success, replay the
		// final request or remove the handle: the caller may issue ordinary
		// file.close to finish the original lifecycle.
		return wholeFileFailure(wholeFileMappingCommittedClosePending, object, err)
	}
	s.rememberClosedHandleLocked(q.Handle, p.ID, q.Session)
	return reply{Object: object, WholeFileStatus: wholeFileDurableClosed}
}

func wholeFileFailure(status string, object *directObject, err error) reply {
	r := failure(err)
	r.WholeFileStatus = status
	r.Object = object
	return r
}

// normalizeWholeFileReply labels errors emitted before directHandle (session,
// handle, quiesce or lease lookup refusal) as definite rejection. Errors after
// the final handler starts already carry pending or unknown status.
func normalizeWholeFileReply(method string, result any) any {
	if method != "direct.publish_commit_close" {
		return result
	}
	r, ok := result.(reply)
	if ok && r.Errno != 0 && r.WholeFileStatus == "" {
		r.WholeFileStatus = wholeFileRejected
	}
	return r
}
