package files

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

const (
	beginPreparePrepared = "prepared"
	beginPrepareFallback = "fallback"
	beginPrepareBusy     = "busy"
	createLeaseFallback  = "fallback"
)

// A request owns only the exact lease it installed through prepare admission.
// This pointer is local resource ownership, never a distributed admission proof.
type directBeginPrepareState struct{ lease *writeLease }

func (s *Server) beginPrepareEnabled() bool {
	history, known := s.cfg.FileSystem.(interface{ HistoryEnabled() bool })
	return known && !history.HistoryEnabled() && s.publishCommitEnabled() && (s.cfg.Encoder == "raw" || s.asyncCompactionEnabled())
}

// beginPrepareBatchEnabled advertises the optional bounded first-window
// request only when the complete whole-file batch path is available. The
// handler reuses each scalar begin/prepare admission, so this capability does
// not widen the set of files, encodings or durability prerequisites.
func (s *Server) beginPrepareBatchEnabled() bool {
	return s != nil && s.beginPrepareEnabled() && s.wholeFileCloseBatchEnabled()
}

// handleDirectBeginPrepare removes one control round trip, retaining the entry
// ageing check, durable Acquire, ordinary placement preparation and a fresh
// Authority view before write credentials are issued.
func (s *Server) handleDirectBeginPrepare(ctx context.Context, p cluster.Principal, q request) (any, error) {
	if !s.beginPrepareEnabled() {
		return reply{BeginPrepareStatus: beginPrepareFallback}, nil
	}
	ref := q.Reference.ref()
	cs := int64(s.cfg.FileSystem.ChunkSize())
	// The authoritative EOF is not available until directBegin captures it.
	// Reject only malformed offsets here; the helper below decides whether the
	// captured image permits this particular first/complete window.
	if cs < 1 || q.Offset < 0 || q.Offset%cs != 0 || (q.Offset != 0 && q.Size != cs) {
		return failure(syscall.EINVAL), nil
	}
	if q.Size < 1 || q.Size > int64(min(s.cfg.MaxIO, s.cfg.FileSystem.ChunkSize())) || q.Descriptor == nil ||
		ref.Codec != "raw" || ref.Manifest != "" || ref.RawSize != q.Size || ref.StoredSize != q.Size ||
		q.Descriptor.NamespaceID != s.cfg.NamespaceID || q.Descriptor.RawHash != ref.Hash || q.Descriptor.RawSize != q.Size ||
		q.Descriptor.Codec != "raw" || q.Descriptor.EncodedSize != q.Size || q.Descriptor.Validate(int64(s.cfg.FileSystem.ChunkSize())) != nil {
		return failure(syscall.EINVAL), nil
	}
	if err := lockContext(ctx, &s.mu); err != nil {
		return nil, err
	}
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	err := s.beginMutationLocked()
	s.mu.Unlock()
	if err != nil {
		return failure(err), nil
	}
	state, success := &directBeginPrepareState{}, false
	defer func() {
		if !success && state.lease != nil {
			s.mu.Lock()
			if s.leases[state.lease.plan.ID] == state.lease {
				s.dropLease(state.lease.plan.ID)
			}
			s.mu.Unlock()
		}
		// Quiesce must also wait for prepare and the exact failed lease cleanup.
		s.endMutation()
	}()
	result, err := s.directBegin(ctx, p, q, state)
	if err != nil {
		return nil, err
	}
	begin := result.(reply)
	if begin.Errno != 0 || begin.BeginPrepareStatus != "" {
		return begin, nil
	}
	if begin.Direct == nil || state.lease == nil {
		return failure(syscall.EIO), nil
	}
	// The dispatcher already checked service generation before this combined
	// request took any mutation ownership. A generation-bound batch issuer
	// proves the captured generation again in the same fresh Authority view
	// that signs non-canonical upload credentials, so a separate middle Gate is
	// redundant for that branch. A canonical hit issues no credentials and
	// therefore takes an explicit Gate after preparation below. Plain batch or
	// scalar issuers retain the historical middle Gate. This prepare cannot
	// publish the namespace; the separate final range performs its own entry
	// Gate and fresh commit admission.
	if s.cfg.IssueBatchAtGeneration == nil && s.cfg.Gate != nil {
		if err := s.cfg.Gate(ctx); err != nil {
			return failure(err), nil
		}
	}
	q.Lease = begin.Direct.ID
	result, err = s.handleDirectPrepare(ctx, p, q)
	if err != nil {
		return nil, err
	}
	prepared := result.(reply)
	if prepared.Errno != 0 {
		return prepared, nil
	}
	if prepared.Object == nil {
		return failure(syscall.EIO), nil
	}
	if s.cfg.IssueBatchAtGeneration != nil && prepared.Object.Existing && s.cfg.Gate != nil {
		if err := s.cfg.Gate(ctx); err != nil {
			return failure(err), nil
		}
	}
	success = true // The client now owns the returned plan; unknown ACKs expire.
	return reply{BeginPrepareStatus: beginPreparePrepared, Direct: begin.Direct, Object: prepared.Object}, nil
}

// beginPrepare retries only an explicit pre-Acquire busy result. An errno,
// transport error, or malformed response never authorizes replay or fallback.
func (f *File) beginPrepare(ctx context.Context, body []byte) (reply, error) {
	return f.beginPrepareAt(ctx, body, 0)
}

// beginPrepareAt fuses direct begin and object preparation for a complete
// fixed window at any chunk-aligned offset. The legacy wrapper above keeps
// whole-file first-window callers source-compatible.
func (f *File) beginPrepareAt(ctx context.Context, body []byte, off int64) (reply, error) {
	item, err := f.beginPrepareRequestAt(body, off)
	if err != nil {
		return reply{}, err
	}
	hash := item.Reference.Ref.Hash
	q := request{Offset: off, Size: item.Size, GrantFormat: item.GrantFormat, Descriptor: item.Descriptor, Reference: item.Reference}
	deadline := time.NewTimer(2 * time.Minute)
	defer deadline.Stop()
	for {
		r, err := f.call(ctx, "direct.begin_prepare", q)
		if err != nil {
			return reply{}, err
		}
		switch r.BeginPrepareStatus {
		case beginPreparePrepared:
			fullChunk := q.Size == int64(f.client.ChunkSize())
			if r.Direct == nil || r.Direct.ID == "" || r.Object == nil || r.Object.ID == "" || r.Direct.Index != int(q.Offset/int64(f.client.ChunkSize())) || r.Direct.Size < 0 || (!fullChunk && r.Direct.Size > q.Size) ||
				r.Object.Ref.Hash != hash || r.Object.Ref.RawSize != q.Size {
				if r.Direct != nil && r.Direct.ID != "" {
					f.abortDirect(r.Direct.ID)
				}
				return reply{}, errors.New("invalid combined upload plan")
			}
			return r, nil
		case beginPrepareFallback, beginPrepareBusy:
			if r.Direct != nil || r.Object != nil {
				return reply{}, errors.New("allocated combined fallback plan")
			}
			if r.BeginPrepareStatus == beginPrepareFallback {
				return r, nil
			}
		default:
			return reply{}, errors.New("missing combined upload status")
		}
		retry := time.NewTimer(2 * time.Millisecond)
		select {
		case <-ctx.Done():
			retry.Stop()
			return reply{}, ctx.Err()
		case <-deadline.C:
			retry.Stop()
			return reply{}, syscall.EAGAIN
		case <-retry.C:
		}
	}
}

func (f *File) beginPrepareRequest(body []byte) (directBeginPrepareBatchItem, error) {
	return f.beginPrepareRequestAt(body, 0)
}

func (f *File) beginPrepareRequestAt(body []byte, off int64) (directBeginPrepareBatchItem, error) {
	if off < 0 {
		return directBeginPrepareBatchItem{}, syscall.EINVAL
	}
	hash := chunk.Hash(body)
	f.client.connectionMu.RLock()
	namespaceID := f.client.info.NamespaceID
	f.client.connectionMu.RUnlock()
	// The raw representation's encoded identity is exactly its raw hash. The
	// request already computed hash above, so reconstruct the descriptor
	// without hashing the complete body a second time.
	d, err := clusterdata.NewRawDescriptor(namespaceID, hash, int64(len(body)))
	if err != nil {
		return directBeginPrepareBatchItem{}, err
	}
	return directBeginPrepareBatchItem{
		Handle:      f.id,
		Size:        int64(len(body)),
		GrantFormat: directGrantFormat,
		Descriptor:  &d,
		Reference:   toWire(chunk.Ref{Hash: hash, RawSize: int64(len(body)), StoredSize: int64(len(body)), Codec: "raw"}),
	}, nil
}

func (f *File) beginPrepareSupported(off int64, size int) bool {
	f.client.connectionMu.RLock()
	enabled := f.client.info.BeginPrepare && f.client.info.PublishCommit && f.client.info.Format.Chunking == "fixed"
	fullWindow := f.client.info.BeginPrepareFullWindow
	rawFirst := f.client.info.RawFirst
	chunkSize := int64(f.client.info.Format.ChunkSize)
	f.client.connectionMu.RUnlock()
	// A non-zero window is safe to prepare without a preimage only when the
	// caller supplies one complete fixed chunk. Partial/non-aligned writes keep
	// the old begin+prepare path, which can read and preserve the old tail.
	return off >= 0 && chunkSize > 0 && off%chunkSize == 0 &&
		(size == int(chunkSize) || off == 0) && enabled &&
		(off == 0 || fullWindow) && (f.client.encoder.Name() == "raw" || rawFirst)
}
