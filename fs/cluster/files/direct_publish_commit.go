package files

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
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
	if err := s.verifyDirectReceipts(q); err != nil {
		return nil, err
	}
	record, err := s.cfg.Store.Publish(ctx, obj.prepared, q.Receipts)
	if err != nil {
		return nil, err
	}
	obj.ref = record.Reference()
	obj.published = true
	return obj, nil
}

func (s *Server) verifyDirectReceipts(q request) error {
	return s.verifyReceiptList(q.Receipts)
}

func (s *Server) verifyReceiptList(receipts []clusterdata.Receipt) error {
	for _, receipt := range receipts {
		key, ok := s.cfg.DataKeys[receipt.NodeID]
		if !ok {
			return syscall.EACCES
		}
		if err := cluster.VerifyReceipt(key.ReceiptKey, clusterdata.ReceiptBytes(receipt), receipt.Signature); err != nil {
			return syscall.EACCES
		}
	}
	return nil
}

// preparedDirectFile is the optional core capability needed to place namespace
// mapping and placement publication in one ordered Authority range.
type preparedDirectFile interface {
	PrepareExternalDirectAdmitted(context.Context, string, int64, chunk.Ref, int, bool, time.Time, meta.CommitAdmission) (*core.PreparedExternalCommit, error)
	DirectBatchItem(string, int64, chunk.Ref, int, bool, time.Time, meta.CommitAdmission) core.ExternalDirectBatchItem
}

// publishCommitCombined proposes placement and its dependent namespace mapping
// as one ordered weighted-Raft range. Each native domain still performs its own
// Apply and Sync, so this removes one proposal round instead of a durability
// step. Unsupported peers keep the scalar publication path.
func (s *Server) publishCommitCombined(ctx context.Context, file externalFile, l *writeLease, q request, obj *preparedObject) (clusterstore.Record, bool, error) {
	return s.publishCommitCombinedMode(ctx, file, l, q, obj, false)
}

// publishCommitCombinedWithProof is restricted to the whole-file final request.
// Its exact namespace tail proof may suppress only core's duplicate
// post-Publish fresh barrier and native metadata Sync. The ordered range's own
// placement and namespace Apply/Sync, RF3 receipts and lease/CAS admission are
// unchanged.
func (s *Server) publishCommitCombinedWithProof(ctx context.Context, file externalFile, l *writeLease, q request, obj *preparedObject) (clusterstore.Record, bool, error) {
	if s.cfg.Store == nil || !s.cfg.Store.SupportsPublishBatchWithProof() {
		return s.publishCommitCombined(ctx, file, l, q, obj)
	}
	return s.publishCommitCombinedMode(ctx, file, l, q, obj, true)
}

func (s *Server) fusedReleasePayloads(ctx context.Context, leases ...*writeLease) ([][]byte, bool) {
	if len(leases) == 0 {
		return nil, false
	}
	for _, lease := range leases {
		if lease == nil || lease.durable == nil {
			return nil, false
		}
	}
	if len(leases) == 1 {
		if s.cfg.FusedRelease == nil {
			return nil, false
		}
		payload, ok := s.cfg.FusedRelease(ctx, *leases[0].durable)
		if !ok || len(payload) == 0 {
			return nil, false
		}
		return [][]byte{payload}, true
	}
	if s.cfg.FusedReleaseBatch != nil {
		records := make([]writerlease.Record, len(leases))
		for index, lease := range leases {
			records[index] = *lease.durable
		}
		if payload, ok := s.cfg.FusedReleaseBatch(ctx, records); ok && len(payload) != 0 {
			return [][]byte{payload}, true
		}
	}
	if s.cfg.FusedRelease == nil {
		return nil, false
	}
	payloads := make([][]byte, len(leases))
	for index, lease := range leases {
		payload, ok := s.cfg.FusedRelease(ctx, *lease.durable)
		if !ok || len(payload) == 0 {
			return nil, false
		}
		payloads[index] = payload
	}
	return payloads, true
}

func (s *Server) publishCommitCombinedMode(ctx context.Context, file externalFile, l *writeLease, q request, obj *preparedObject, withProof bool) (clusterstore.Record, bool, error) {
	prepared, ok := file.(preparedDirectFile)
	if !ok {
		return clusterstore.Record{}, false, core.ErrPreparedExternalUnsupported
	}
	// Signature verification is the client's proof boundary and is not implied
	// by the placement plan's receipt-field checks.
	if err := s.verifyDirectReceipts(q); err != nil {
		return clusterstore.Record{}, false, err
	}
	descriptor := obj.prepared.Record.Descriptor
	key, _ := chunk.Key(descriptor.RawHash)
	canonical := obj.prepared.Record.Reference()
	existing, err := s.cfg.Store.Lookup(ctx, key)
	switch {
	case err == nil:
		if existing.Descriptor.RawHash != descriptor.RawHash || existing.Descriptor.RawSize != descriptor.RawSize {
			return clusterstore.Record{}, false, syscall.EIO
		}
		canonical = existing.Reference()
	case errors.Is(err, backend.ErrNotFound):
	default:
		return clusterstore.Record{}, false, err
	}
	size := l.plan.Size
	if !l.window {
		size = max(l.plan.Size, l.end)
	}
	releasePayloads, fusedRelease := s.fusedReleasePayloads(ctx, l)
	plan, err := prepared.PrepareExternalDirectAdmitted(ctx, l.plan.Version, size, l.plan.Ref.ref(), l.plan.Index, l.window, l.plan.Expires, s.leaseAdmission(l))
	if err != nil {
		return clusterstore.Record{}, false, err
	}
	defer plan.Abort()
	extend := func(call context.Context, got []clusterstore.Record, first uint64) (clusterstore.BatchDependency, error) {
		if len(got) != 1 {
			return clusterstore.BatchDependency{}, errors.New("placement publication returned an unexpected record count")
		}
		record := got[0]
		ref := record.Reference()
		if _, err := checkedCanonical(ref, descriptor.RawHash, descriptor.RawSize); err != nil {
			return clusterstore.BatchDependency{}, err
		}
		if ref != canonical {
			return clusterstore.BatchDependency{}, errors.New("placement publication selected an unexpected canonical reference")
		}
		if err := plan.BindWindow(call, ref, first); err != nil {
			return clusterstore.BatchDependency{}, err
		}
		commands := []clustermeta.DomainPayload{{Domain: "namespace", Payload: plan.Payload()}}
		if fusedRelease {
			for _, payload := range releasePayloads {
				commands = append(commands, clustermeta.DomainPayload{Domain: writerlease.Domain, Payload: payload})
			}
		}
		dependency := clusterstore.BatchDependency{
			Commands: commands,
			Publish:  func() error { return plan.Publish(ctx, first) },
			Abort:    plan.Abort,
		}
		if withProof {
			dependency.PublishWithProof = func(proof *clustermeta.PostCommitProof) error {
				if proof == nil {
					// Keep a missing proof as a truly absent optional
					// capability; passing a typed nil through the interface
					// would force every consumer to re-establish that fact.
					return plan.Publish(ctx, first)
				}
				return plan.PublishCommitted(ctx, first, proof)
			}
		}
		return dependency, nil
	}
	publications := []clusterstore.Publication{{Prepared: obj.prepared, Receipts: q.Receipts}}
	var records []clusterstore.Record
	if withProof {
		var proof *clustermeta.PostCommitProof
		records, proof, err = s.cfg.Store.PublishBatchWithProof(ctx, publications, extend)
		if proof != nil {
			defer proof.Revoke()
		}
	} else {
		records, err = s.cfg.Store.PublishBatchWith(ctx, publications, extend)
	}
	if err != nil {
		return clusterstore.Record{}, false, err
	}
	if len(records) != 1 {
		return clusterstore.Record{}, false, errors.Join(clustermeta.ErrIndeterminate, errors.New("combined publication returned no canonical record"))
	}
	s.enqueueCompaction(l, []chunk.Ref{records[0].Reference()})
	return records[0], fusedRelease, nil
}

// publishCommitDirect saves one control request. When the weighted batch
// capability and the core prepared plan are both available, placement
// publication and the dependent namespace mapping share one ordered Raft range;
// otherwise the two original Authority transactions run unchanged. A namespace
// failure can leave the object published; only a successful native commit drops
// the local plan and queues normal lease cleanup.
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
	if s.cfg.Store.SupportsPublishBatch() {
		if _, ok := file.(preparedDirectFile); ok {
			record, fusedRelease, err := s.publishCommitCombined(ctx, file, l, q, obj)
			if err == nil {
				obj.ref = record.Reference()
				obj.published = true
				if fusedRelease {
					s.dropLeaseCommitted(q.Lease)
				} else {
					s.dropLease(q.Lease)
				}
				return reply{Object: &directObject{ID: q.ObjectID, Ref: toWire(obj.ref), Existing: true}}
			}
			if !errors.Is(err, core.ErrPreparedExternalUnsupported) {
				// A definite rejection, expired lease or proposal ambiguity must
				// never be replayed through the scalar path.
				return failure(s.leaseError(err))
			}
		}
	}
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
	rawFirst := f.client.info.RawFirst
	f.client.connectionMu.RUnlock()
	return enabled && (f.client.encoder.Name() == "raw" || rawFirst)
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
	return f.finishRawWindow(ctx, plan, hash, int64(len(next)), obj, receipts)
}

func (f *File) finishRawWindow(ctx context.Context, plan *directPlan, hash string, size int64, obj directObject, receipts []clusterdata.Receipt) error {
	// Preserve renewal after every PUT has joined, before the final mutation.
	var err error
	*plan, err = f.renewDirectIfNeeded(ctx, *plan)
	if err != nil {
		return err
	}
	if obj.Existing {
		canonical, err := checkedCanonical(obj.Ref.ref(), hash, size)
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
	_, err = checkedCanonical(ack.Object.Ref.ref(), hash, size)
	return err
}
