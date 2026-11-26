package files

import (
	"context"
	"errors"
	"syscall"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

// publishCommitEnabled is an optional protocol capability, independent of the
// on-disk volume version. This first form publishes one complete fixed window.
func (s *Server) publishCommitEnabled() bool {
	return s.cfg.Store != nil && s.cfg.FileSystem.Format().Chunking == "fixed"
}

// publishDirectObject retains the ordinary publish operation: receipt
// signatures precede placement publication, which may select another writer's
// canonical codec or volume. It does not commit a file mapping or drop a lease.
// The caller holds Server.mu and the shared inode gate.
func (s *Server) publishDirectObject(ctx context.Context, l *writeLease, q request) (*preparedObject, error) {
	obj := l.objects[q.ObjectID]
	if obj == nil {
		return nil, syscall.EINVAL
	}
	for _, receipt := range q.Receipts {
		key, ok := s.cfg.DataKeys[receipt.NodeID]
		if !ok {
			return nil, syscall.EACCES
		}
		if err := cluster.VerifyReceipt(key.ReceiptKey, clusterdata.ReceiptBytes(receipt), receipt.Signature); err != nil {
			return nil, syscall.EACCES
		}
	}
	record, err := s.cfg.Store.Publish(ctx, obj.prepared, q.Receipts)
	if err != nil {
		return nil, err
	}
	obj.ref = record.Reference()
	obj.published = true
	return obj, nil
}

// publishCommitDirect saves one control request. Placement and namespace keep
// their separate existing Authority transactions and durable confirmation
// boundaries. A namespace failure can leave the object published; only a
// successful native commit drops the local plan and queues normal lease cleanup.
func (s *Server) publishCommitDirect(ctx context.Context, file externalFile, l *writeLease, q request) reply {
	if err := ctx.Err(); err != nil {
		return failure(err)
	}
	if !s.publishCommitEnabled() || l.append || len(q.References) != 0 || q.Reference.ref() != (chunk.Ref{}) || len(q.Receipts) != clusterstore.Replicas {
		return failure(syscall.EINVAL)
	}
	obj := l.objects[q.ObjectID]
	if obj == nil || obj.prepared.Record.Descriptor.Codec != "raw" {
		return failure(syscall.EINVAL)
	}
	// Do not take an expected hash/location from the client. Prepare already
	// bound this descriptor to the uploaded complete window and owning lease.
	descriptor := obj.prepared.Record.Descriptor
	published, err := s.publishDirectObject(ctx, l, q)
	if err != nil {
		return failure(err)
	}
	// This is the same canonical validation the old client performs between
	// publish and commit, now before the namespace mutation in this handler.
	canonical, err := checkedCanonical(published.ref, descriptor.RawHash, descriptor.RawSize)
	if err != nil {
		return failure(err)
	}
	if err := ctx.Err(); err != nil {
		return failure(err)
	}
	if err := s.commitDirect(ctx, file, l, []wireRef{toWire(canonical)}); err != nil {
		return failure(s.leaseError(err))
	}
	s.dropLease(q.Lease)
	return reply{Object: &directObject{ID: q.ObjectID, Ref: toWire(canonical), Existing: true}}
}

func (f *File) publishCommitSupported() bool {
	f.client.connectionMu.RLock()
	enabled := f.client.info.PublishCommit && f.client.info.Format.Chunking == "fixed"
	f.client.connectionMu.RUnlock()
	return enabled && f.client.encoder.Name() == "raw"
}

// assembleWriteWindow owns its returned bytes, including the preserved
// preimage for a partial overwrite. It is shared by the original upload path
// and the optional final fixed/raw window path.
func (f *File) assembleWriteWindow(ctx context.Context, plan *directPlan, body []byte, off int64) ([]byte, error) {
	cs := int64(f.client.ChunkSize())
	size := min(cs, max(plan.Size, off+int64(len(body)))-int64(plan.Index)*cs)
	if size < 0 || size > cs {
		return nil, errors.New("invalid write range")
	}
	next := make([]byte, int(size))
	if off%cs != 0 || int64(len(body)) < plan.Ref.ref().RawSize {
		raw, err := f.client.readWindow(ctx, *plan)
		if err != nil {
			return nil, err
		}
		copy(next, raw)
	}
	copy(next[int(off%cs):], body)
	return next, nil
}

// writeFinalRawWindow is called only by writeWindow, never by the generic
// writeLeaf or append/CDC paths. PUTs all join before renewal or publication;
// the request owns its receipts until the synchronous control call returns.
func (f *File) writeFinalRawWindow(ctx context.Context, plan *directPlan, body []byte, off int64) error {
	next, err := f.assembleWriteWindow(ctx, plan, body, off)
	if err != nil {
		return err
	}
	hash := chunk.Hash(next)
	obj, receipts, err := f.uploadLeaf(ctx, plan, next, hash, directObject{})
	if err != nil {
		return err
	}
	// Preserve renewal after every PUT has joined, before the final mutation.
	*plan, err = f.renewDirectIfNeeded(ctx, *plan)
	if err != nil {
		return err
	}
	if obj.Existing {
		canonical, err := checkedCanonical(obj.Ref.ref(), hash, int64(len(next)))
		if err != nil {
			return err
		}
		_, err = f.call(ctx, "direct.commit", request{Lease: plan.ID, Reference: toWire(canonical)})
		return err
	}
	ack, err := f.call(ctx, "direct.publish_commit", request{Lease: plan.ID, ObjectID: obj.ID, Receipts: receipts})
	if err != nil {
		// Neither a control error nor a lost ACK authorizes replay/fallback.
		return err
	}
	if ack.Object == nil || ack.Object.ID != obj.ID || !ack.Object.Existing {
		return errors.New("missing committed canonical object reference")
	}
	_, err = checkedCanonical(ack.Object.Ref.ref(), hash, int64(len(next)))
	return err
}
