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

// publishCommitCloseDirect is the optional last control request for a new
// fixed/raw file whose complete first window came from create-with-lease. It
// performs the original combined placement/namespace publication and then the
// original file.close lifecycle under the same Server.mu -> file.mu gates.
// Only a successful core fresh Sync/Close returns durable_closed.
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
	if !s.wholeFileCloseEnabled() || f == nil || l == nil {
		return wholeFileFailure(wholeFileRejected, nil, syscall.ENOSYS)
	}
	if _, ok := file.(preparedDirectFile); !ok {
		return wholeFileFailure(wholeFileRejected, nil, core.ErrPreparedExternalUnsupported)
	}
	if !l.createFirst || l.append || !l.window || l.plan.Index != 0 || l.end != l.plan.Size ||
		l.plan.Ref.ref() != (chunk.Ref{}) || len(q.References) != 0 || q.Reference.ref() != (chunk.Ref{}) ||
		len(l.objects) != 1 || l.pendingObjects != 0 || l.durable == nil {
		return wholeFileFailure(wholeFileRejected, nil, syscall.ESTALE)
	}
	obj := l.objects[q.ObjectID]
	if obj == nil || q.ObjectID == "" {
		return wholeFileFailure(wholeFileRejected, nil, syscall.EINVAL)
	}
	descriptor := obj.prepared.Record.Descriptor
	if descriptor.Codec != "raw" || descriptor.NamespaceID != s.cfg.NamespaceID ||
		descriptor.RawSize != l.plan.Size || descriptor.RawSize != l.end ||
		descriptor.Validate(int64(s.cfg.FileSystem.ChunkSize())) != nil {
		return wholeFileFailure(wholeFileRejected, nil, syscall.EINVAL)
	}
	if obj.prepared.Existing {
		if !obj.published || obj.ref != obj.prepared.Record.Reference() || len(q.Receipts) != 0 {
			return wholeFileFailure(wholeFileRejected, nil, syscall.EINVAL)
		}
	} else if obj.published || len(q.Receipts) != clusterstore.Replicas {
		// replicas is the placement RF3 constant used by the original final
		// publication. Importing it directly keeps the wire contract explicit.
		return wholeFileFailure(wholeFileRejected, nil, syscall.EINVAL)
	}
	if err := ctx.Err(); err != nil {
		return wholeFileFailure(wholeFileRejected, nil, err)
	}
	committed := reply{}
	if obj.prepared.Existing {
		publicationStarted = true
		if err := s.commitDirect(ctx, file, l, []wireRef{toWire(obj.ref)}); err != nil {
			if errors.Is(err, clustermeta.ErrIndeterminate) {
				s.enterCreateLeaseRecoveryLocked()
			}
			// The core commit can publish the namespace mapping and then fail
			// its metadata Sync barrier. A plain error therefore cannot prove
			// that this canonical-hit branch was rejected.
			return wholeFileFailure(wholeFileOutcomeUnknown, nil, s.leaseError(err))
		}
		s.dropLease(q.Lease)
		committed.Object = &directObject{ID: q.ObjectID, Ref: toWire(obj.ref), Existing: true}
	} else {
		// The whole-file capability is advertised only when the placement store
		// supports the combined range. Call the proof lane only for this exact
		// new-object final request; ordinary direct.publish_commit retains the
		// existing helper and its full post-Publish durability path.
		publicationStarted = true
		record, fusedRelease, err := s.publishCommitCombinedWithProof(ctx, file, l, q, obj)
		if err != nil {
			status := wholeFileRejected
			if errors.Is(err, clustermeta.ErrIndeterminate) {
				s.enterCreateLeaseRecoveryLocked()
				status = wholeFileOutcomeUnknown
			}
			return wholeFileFailure(status, nil, s.leaseError(err))
		}
		obj.ref = record.Reference()
		obj.published = true
		if fusedRelease {
			s.dropLeaseCommitted(q.Lease)
		} else {
			s.dropLease(q.Lease)
		}
		committed.Object = &directObject{ID: q.ObjectID, Ref: toWire(obj.ref), Existing: true}
	}
	if committed.Object == nil || committed.Object.ID != q.ObjectID || !committed.Object.Existing {
		return wholeFileFailure(wholeFileMappingCommittedClosePending, committed.Object, errors.New("whole-file publication returned an invalid canonical object"))
	}
	if err := s.closeHandleLocked(ctx, q, f, "file.close"); err != nil {
		// The mapping is already durable. Do not report success, replay the
		// final request or remove the handle: the caller may issue ordinary
		// file.close to finish the original lifecycle.
		return wholeFileFailure(wholeFileMappingCommittedClosePending, committed.Object, err)
	}
	s.rememberClosedHandleLocked(q.Handle, p.ID, q.Session)
	return reply{Object: committed.Object, WholeFileStatus: wholeFileDurableClosed}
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
