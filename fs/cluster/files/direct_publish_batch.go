package files

import (
	"context"
	"encoding/json"
	"errors"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

const directPublishBatchObjects = clusterstore.MaxPublishBatch

// This bounds the complete filesystem request/reply JSON payload, not an RPC
// frame or its authenticated identity envelope. The original RPC fitsFrame
// check independently enforces the Files transport's 4 MiB limit.
const directPublishBatchBytes = 256 << 10

type directPublication struct {
	ObjectID string                `json:"object_id"`
	Receipts []clusterdata.Receipt `json:"receipts"`
}

func (s *Server) publishBatchEnabled() bool {
	return s.cfg.Store != nil && s.cfg.Store.SupportsPublishBatch() && s.cfg.FileSystem.Format().Chunking == chunk.FastCDC
}

func (f *File) publishBatchSupported() bool {
	f.client.connectionMu.RLock()
	defer f.client.connectionMu.RUnlock()
	return f.client.info.PublishBatch && f.client.info.Format.Chunking == chunk.FastCDC
}

// publishDirectBatch runs under the unchanged Server.mu -> shared file.mu
// gates. It publishes objects only; mapping, final renewal and post-publication
// lease/expiry/CAS admission remain the separate original direct.commit.
func (s *Server) publishDirectBatch(ctx context.Context, lease *writeLease, q request) reply {
	if !s.publishBatchEnabled() {
		return failure(syscall.ENOTSUP)
	}
	if len(q.Publications) < 1 || len(q.Publications) > directPublishBatchObjects || q.ObjectID != "" || len(q.Receipts) != 0 || len(q.References) != 0 || q.Reference.ref() != (chunk.Ref{}) || q.Descriptor != nil || q.Expected != nil || q.SourceExpected != nil {
		return failure(syscall.EINVAL)
	}
	objects := make([]*preparedObject, len(q.Publications))
	publications := make([]clusterstore.Publication, len(q.Publications))
	seen := make(map[string]bool, len(q.Publications))
	for i, item := range q.Publications {
		if item.ObjectID == "" || len(item.ObjectID) > 128 || seen[item.ObjectID] || len(item.Receipts) != clusterstore.Replicas {
			return failure(syscall.EINVAL)
		}
		seen[item.ObjectID] = true
		obj := lease.objects[item.ObjectID]
		if obj == nil || obj.published || obj.prepared.Existing {
			return failure(syscall.EINVAL)
		}
		// Verify the entire page, including its last receipt, before the
		// Authority callback can propose even the first command.
		for _, receipt := range item.Receipts {
			key, ok := s.cfg.DataKeys[receipt.NodeID]
			if !ok || cluster.VerifyReceipt(key.ReceiptKey, clusterdata.ReceiptBytes(receipt), receipt.Signature) != nil {
				return failure(syscall.EACCES)
			}
		}
		objects[i] = obj
		publications[i] = clusterstore.Publication{Prepared: obj.prepared, Receipts: item.Receipts}
	}
	records, err := s.cfg.Store.PublishBatch(ctx, publications)
	if err != nil {
		// A prefix or late Apply may already be durable. Never retry, publish
		// scalar, or return any confirmed subset of the page.
		return failure(err)
	}
	if len(records) != len(objects) {
		return failure(errors.New("incomplete canonical publication batch"))
	}
	result := reply{Objects: make([]directObject, len(objects))}
	for i, record := range records {
		d := objects[i].prepared.Record.Descriptor
		ref, err := checkedCanonical(record.Reference(), d.RawHash, d.RawSize)
		if err != nil {
			return failure(err)
		}
		result.Objects[i] = directObject{ID: q.Publications[i].ObjectID, Ref: toWire(ref), Existing: true}
	}
	encoded, err := json.Marshal(result)
	if err != nil || len(encoded) > directPublishBatchBytes {
		return failure(syscall.E2BIG)
	}
	// No response-validation failure can leave a partially marked local page.
	for i, obj := range objects {
		obj.ref, obj.published = result.Objects[i].Ref.ref(), true
	}
	return result
}

type pendingPublication struct {
	index       int
	publication directPublication
	encodedSize int
	hash        string
	size        int64
}

// publicationBatchSizeCache holds the exact fixed JSON envelope size for one
// upload window. File.generation rejects a reconnect while this window is in
// flight, but the session is still checked so callers outside the hot path
// cannot accidentally reuse a stale size.
type publicationBatchSizeCache struct {
	id           string
	session      string
	handle       string
	envelopeSize int
	valid        bool
}

// publicationBatchRequest includes the same immutable handle and generation's
// session that File.call adds. A reconnect cannot silently change either: the
// actual handleCall still rejects this File's old generation before sending.
func (f *File) publicationBatchRequest(id string, page []pendingPublication) (request, error) {
	q := request{Lease: id, Handle: f.id, Publications: make([]directPublication, len(page))}
	f.client.connectionMu.RLock()
	q.Session = f.client.session
	f.client.connectionMu.RUnlock()
	for i, item := range page {
		q.Publications[i] = item.publication
	}
	encoded, err := json.Marshal(q)
	if err != nil {
		return request{}, err
	}
	if len(page) > directPublishBatchObjects || len(encoded) > directPublishBatchBytes {
		return request{}, syscall.E2BIG
	}
	return q, nil
}

// publicationBatchRequestSizeWithEncoded computes the exact JSON request size
// from the already accumulated publication bytes. Each pending item is
// marshaled once when it enters the page; the final flush still calls
// publicationBatchRequest, which remains the sole source of wire bytes.
func (f *File) publicationBatchRequestSizeWithEncoded(id string, count, encodedPublications int) (int, error) {
	var cache publicationBatchSizeCache
	return f.publicationBatchRequestSizeWithEncodedCached(id, count, encodedPublications, &cache)
}

func (f *File) publicationBatchRequestSizeWithEncodedCached(id string, count, encodedPublications int, cache *publicationBatchSizeCache) (int, error) {
	if count > directPublishBatchObjects || count < 0 || encodedPublications < 0 {
		return 0, syscall.E2BIG
	}
	f.client.connectionMu.RLock()
	session := f.client.session
	f.client.connectionMu.RUnlock()
	if cache == nil || !cache.valid || cache.id != id || cache.session != session || cache.handle != f.id {
		envelope, err := json.Marshal(request{Lease: id, Session: session, Handle: f.id})
		if err != nil {
			return 0, err
		}
		if cache == nil {
			cache = &publicationBatchSizeCache{}
		}
		cache.id, cache.session, cache.handle = id, session, f.id
		cache.envelopeSize, cache.valid = len(envelope), true
	}
	if count == 0 {
		return cache.envelopeSize, nil
	}
	// The envelope begins with '{'; the publications field is followed by a
	// comma and the remaining exact envelope bytes. encodedPublications is
	// the sum of item bytes; one separator is needed between each pair.
	return len(`{"publications":[`) + encodedPublications + count - 1 + cache.envelopeSize + 1, nil
}

func (f *File) publicationBatchRequestSize(id string, page []pendingPublication) (int, error) {
	if len(page) > directPublishBatchObjects {
		return 0, syscall.E2BIG
	}
	encodedPublications := 0
	for _, item := range page {
		encodedSize := item.encodedSize
		if encodedSize == 0 {
			encoded, marshalErr := json.Marshal(item.publication)
			if marshalErr != nil {
				return 0, marshalErr
			}
			encodedSize = len(encoded)
		}
		encodedPublications += encodedSize
	}
	return f.publicationBatchRequestSizeWithEncoded(id, len(page), encodedPublications)
}

// renewPublicationWindow retains an Append call's local Index/preimage while
// refreshing the common durable lease. The reply describes the original full
// Append plan, as it does in the existing object-ticket renewal path.
func (f *File) renewPublicationWindow(ctx context.Context, plan *directPlan) error {
	f.client.connectionMu.RLock()
	supported := f.client.info.WriterRenew
	f.client.connectionMu.RUnlock()
	if !supported || plan.LeaseEpoch == 0 || plan.RenewAfter.IsZero() || time.Now().Before(plan.RenewAfter) {
		return nil
	}
	r, err := f.call(ctx, "direct.renew", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence})
	if err != nil {
		return err
	}
	if !validRenewedDirectObjectPlan(*plan, r.Direct) {
		return errors.New("invalid renewed publication window lease")
	}
	mergeDirectLease(plan, *r.Direct)
	return nil
}

// uploadBatchLeaves owns only a bounded page of joined PUT receipts and leaf
// identities. uploadLeaf releases its raw/encoded call-local buffers only after
// all RF3 PUT goroutines have returned. No page retains a leaf buffer.
func (f *File) uploadBatchLeaves(ctx context.Context, plan *directPlan, raw []byte, spans []chunk.Span, probes []contentProbe, existing []directObject) ([]chunk.Ref, error) {
	canonical := make([]chunk.Ref, len(spans))
	page := make([]pendingPublication, 0, directPublishBatchObjects)
	pagePublicationBytes := 0
	var sizeCache publicationBatchSizeCache
	flush := func() error {
		if len(page) == 0 {
			return nil
		}
		if err := f.renewPublicationWindow(ctx, plan); err != nil {
			return err
		}
		q, err := f.publicationBatchRequest(plan.ID, page)
		if err != nil {
			return err
		}
		r, err := f.call(ctx, "direct.publish_batch", q)
		if err != nil {
			return err
		}
		// This caps the decoded canonical reply. The server independently
		// caps its actual reply JSON; untrusted unknown wire fields remain
		// subject to the original RPC transport limit, not this re-encoding.
		encoded, err := json.Marshal(r)
		if err != nil || len(encoded) > directPublishBatchBytes || len(r.Objects) != len(page) {
			return errors.New("invalid canonical publication batch response")
		}
		for i, item := range page {
			object := r.Objects[i]
			if object.ID != item.publication.ObjectID || !object.Existing || len(object.Grants) != 0 {
				return errors.New("invalid canonical publication batch identity")
			}
			ref, err := checkedCanonical(object.Ref.ref(), item.hash, item.size)
			if err != nil {
				return err
			}
			canonical[item.index] = ref
		}
		clear(page)
		page = page[:0]
		pagePublicationBytes = 0
		return nil
	}
	for i, span := range spans {
		obj, receipts, err := f.uploadLeaf(ctx, plan, raw[span.Start:span.End], probes[i].Hash, existing[i])
		if err != nil {
			return nil, err
		}
		if obj.Existing {
			canonical[i], err = checkedCanonical(obj.Ref.ref(), probes[i].Hash, probes[i].RawSize)
			if err != nil {
				return nil, err
			}
			continue
		}
		publication := directPublication{ObjectID: obj.ID, Receipts: receipts}
		encodedPublication, err := json.Marshal(publication)
		if err != nil {
			return nil, err
		}
		item := pendingPublication{index: i, publication: publication, encodedSize: len(encodedPublication), hash: probes[i].Hash, size: probes[i].RawSize}
		itemBytes := len(encodedPublication)
		candidate := append(page, item)
		candidatePublicationBytes := pagePublicationBytes + itemBytes
		candidateSize, err := f.publicationBatchRequestSizeWithEncodedCached(plan.ID, len(candidate), candidatePublicationBytes, &sizeCache)
		if err != nil {
			return nil, err
		}
		if candidateSize > directPublishBatchBytes {
			if len(page) == 0 {
				return nil, syscall.E2BIG
			}
			if err := flush(); err != nil {
				return nil, err
			}
			candidate = append(page, item)
			candidatePublicationBytes = itemBytes
			candidateSize, err = f.publicationBatchRequestSizeWithEncodedCached(plan.ID, len(candidate), candidatePublicationBytes, &sizeCache)
			if err != nil {
				return nil, err
			}
			if candidateSize > directPublishBatchBytes {
				return nil, syscall.E2BIG
			}
		}
		page = candidate
		pagePublicationBytes = candidatePublicationBytes
		if len(page) == directPublishBatchObjects {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return canonical, nil
}
