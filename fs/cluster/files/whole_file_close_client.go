package files

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/meta"
)

type WholeFileCloseOutcome string

const (
	WholeFileCloseUnknown                      WholeFileCloseOutcome = "unknown"
	WholeFileCloseRejected                     WholeFileCloseOutcome = "rejected"
	WholeFileCloseDurableClosed                WholeFileCloseOutcome = "durable_closed"
	WholeFileCloseMappingCommittedClosePending WholeFileCloseOutcome = "mapping_committed_close_pending"
)

// WholeFileClosePath records which executable branch handled a request. It is
// response evidence, never an admission proof and never derived from negotiated
// capability alone.
type WholeFileClosePath string

const (
	WholeFileClosePathCombined            WholeFileClosePath = "combined"
	WholeFileClosePathOrdinaryFallback    WholeFileClosePath = "ordinary_fallback"
	WholeFileClosePathCreateLeaseFallback WholeFileClosePath = "create_lease_fallback"
)

// WholeFileCloseObject is the canonical object confirmed by the final server
// request. It is retained when the mapping committed but the fresh core close
// failed, or when an unknown response may already have completed the mapping.
type WholeFileCloseObject struct {
	ID  string
	Ref chunk.Ref
}

// WholeFileCloseResult reports the exact whole-file outcome. File is non-nil
// whenever a server handle exists. Closed is true only for DurableClosed.
// MappingCommittedClosePending retains both Object and File for an ordinary
// file.close retry. Unknown never authorizes replay of the final request;
// callers may use ordinary Close to release or confirm the retained handle.
type WholeFileCloseResult struct {
	Entry   meta.Entry
	File    *File
	Object  *WholeFileCloseObject
	Path    WholeFileClosePath
	Outcome WholeFileCloseOutcome
	Closed  bool
}

// HasWholeFileClose reports whether this session's server and immutable volume
// capabilities permit the optional new-file whole-window close request.
func (c *Client) HasWholeFileClose() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.hasWholeFileCloseLocked(c.info)
}

// hasWholeFileCloseLocked requires c.connectionMu to be held, or otherwise
// guarantees that info is an immutable single-connection snapshot. The size
// limit is returned from that same snapshot so reconnect cannot mix a new
// capability or MaxIO with the pre-check used by a request.
func (c *Client) hasWholeFileCloseLocked(info VolumeInfo) bool {
	return info.WholeFileClose && info.CreateWithLease && info.BeginPrepare &&
		info.PublishCommit && info.Format.Chunking == "fixed" && c.encoder != nil && (c.encoder.Name() == "raw" || info.RawFirst)
}

// CreateDataWriteClose creates one fixed/raw file and writes its complete first
// window. On a server advertising CreatePrepare the first two control operations
// share one fused request; otherwise they remain separate. Both forms then use
// three RF3 PUTs (zero for a canonical hit) and one combined
// publish/mapping/fresh-Sync/Close request. Unsupported peers fall back before
// any mutation to the ordinary create/write/sync/close path.
//
// A final transport error means the outcome is unknown. The returned File must
// not be used to repeat the final request; callers may Close it to release the
// handle. A mapping can therefore already be durable even when this method does
// not report Closed.
//
// EnableWholeFileCoalescing opts this Client into aggregating concurrent calls
// of this method into the same K-file create/prepare/publish batch protocol.
// That lane keeps every call's own session/handle, lease/fence/epoch/CAS,
// receipts and durable_closed result; see whole_file_coalescer.go. It is off by
// default and never changes the wire or volume format.
func (c *Client) CreateDataWriteClose(ctx context.Context, parent uint64, name string, body []byte) (WholeFileCloseResult, error) {
	if c == nil {
		return WholeFileCloseResult{Outcome: WholeFileCloseRejected}, syscall.EINVAL
	}
	c.connectionMu.RLock()
	info := c.info
	capable := c.hasWholeFileCloseLocked(info)
	batchCapable := c.hasWholeFileCloseBatchLocked(info)
	c.connectionMu.RUnlock()
	limit := min(int(info.Format.ChunkSize), info.MaxIO)
	if len(body) < 1 || len(body) > limit {
		return WholeFileCloseResult{Outcome: WholeFileCloseRejected}, syscall.EINVAL
	}
	if !capable {
		return c.createDataWriteCloseFallback(ctx, parent, name, body)
	}
	if batchCapable {
		if co := c.coalescer.Load(); co != nil {
			release, bypass := co.reserveCall()
			defer release()
			if bypass {
				return c.createDataWriteCloseDirect(ctx, parent, name, body, info)
			}
			result, err, handled := co.request(ctx, parent, name, body)
			if handled {
				return result, err
			}
		}
	}
	return c.createDataWriteCloseDirect(ctx, parent, name, body, info)
}

// createDataWriteCloseDirect is the exact scalar combined lane. The coalescer
// calls it for a lone pending request and for a batch that was definitely
// refused before any mutation; the same capability snapshot and admission
// sequence are preserved in both cases.
func (c *Client) createDataWriteCloseDirect(ctx context.Context, parent uint64, name string, body []byte, info VolumeInfo) (WholeFileCloseResult, error) {
	done := c.metadataCache.beginMutation()
	defer done()
	hash := chunk.Hash(body)

	var file *File
	var prepared reply
	var err error
	consumed := false
	if info.CreatePrepare {
		var eligible bool
		file, prepared, eligible, err = c.createDataWithLeasePrepare(ctx, parent, name, info.NamespaceID, body)
		consumed = eligible
		if !eligible && err != nil {
			return WholeFileCloseResult{Outcome: WholeFileCloseRejected}, err
		}
		if eligible {
			if file != nil {
				result := WholeFileCloseResult{Entry: file.Entry(), File: file, Path: WholeFileClosePathCombined, Outcome: WholeFileCloseUnknown}
				if err != nil {
					return result, err
				}
			}
			if file == nil {
				return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, errors.Join(err, errors.New("fused create/prepare retained no handle"))
			}
		}
	}
	if !consumed {
		created, createErr := c.CreateDataWithLease(ctx, parent, name, int64(len(body)))
		if createErr != nil {
			return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, createErr
		}
		var ok bool
		file, ok = created.(*File)
		if !ok || file == nil {
			_ = created.Close(ctx)
			return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, errors.New("whole-file create returned an unknown handle")
		}
		if !file.HasFirstWriteLease() {
			// The server proved before proposal that its optional create path was
			// unavailable and returned the ordinary create handle. Continue on that
			// already-created handle; never create a second name.
			result := WholeFileCloseResult{Entry: file.Entry(), File: file, Path: WholeFileClosePathCreateLeaseFallback, Outcome: WholeFileCloseUnknown}
			result.Outcome, err = writeSyncClose(ctx, file, body)
			result.Closed = err == nil && result.Outcome == WholeFileCloseDurableClosed
			return result, err
		}
	}
	result := WholeFileCloseResult{Entry: file.Entry(), File: file, Path: WholeFileClosePathCombined, Outcome: WholeFileCloseUnknown}

	file.writeMu.Lock()
	defer file.writeMu.Unlock()
	createPlan := *file.createPlan
	if prepared.BeginPrepareStatus != beginPreparePrepared {
		prepared, err = file.beginPrepare(ctx, body)
		if err != nil {
			return result, err
		}
	}
	if prepared.BeginPrepareStatus != beginPreparePrepared || prepared.Direct == nil || prepared.Object == nil {
		return result, errors.New("whole-file first-window preparation was unavailable")
	}
	plan := *prepared.Direct
	if !validWholeFileCreatePlan(createPlan, plan, int64(len(body))) {
		file.abortDirect(plan.ID)
		return result, errors.New("whole-file create lease identity changed")
	}
	object := *prepared.Object
	var receipts []clusterdata.Receipt
	if object.Existing {
		if _, err := checkedCanonical(object.Ref.ref(), hash, int64(len(body))); err != nil {
			return result, err
		}
	} else {
		object, receipts, err = file.uploadPreparedObject(ctx, &plan, body, object)
		if err != nil {
			file.abortDirect(plan.ID)
			return result, err
		}
	}
	plan, err = file.renewDirectIfNeeded(ctx, plan)
	if err != nil {
		return result, err
	}
	ack, err := file.call(ctx, "direct.publish_commit_close", request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts})
	if ack.Object != nil && ack.Object.ID == object.ID {
		result.Object = &WholeFileCloseObject{ID: ack.Object.ID, Ref: ack.Object.Ref.ref()}
	}
	if err != nil {
		// This request may have committed the mapping and closed the handle.
		// It is never replayed or followed by a scalar final mutation.
		switch ack.WholeFileStatus {
		case wholeFileMappingCommittedClosePending:
			result.Outcome = WholeFileCloseMappingCommittedClosePending
		case wholeFileRejected:
			result.Outcome = WholeFileCloseRejected
		case wholeFileOutcomeUnknown:
			result.Outcome = WholeFileCloseUnknown
		default:
			if ack.Errno != 0 {
				result.Outcome = WholeFileCloseRejected
			} else {
				result.Outcome = WholeFileCloseUnknown
			}
		}
		return result, err
	}
	if ack.WholeFileStatus != wholeFileDurableClosed || ack.Object == nil || ack.Object.ID != object.ID || !ack.Object.Existing {
		result.Outcome = WholeFileCloseUnknown
		return result, errors.New("whole-file final response did not confirm durable close")
	}
	if _, err := checkedCanonical(ack.Object.Ref.ref(), hash, int64(len(body))); err != nil {
		result.Outcome = WholeFileCloseUnknown
		return result, err
	}
	file.mu.Lock()
	file.closed = true
	file.createPlan = nil
	file.mu.Unlock()
	result.Outcome, result.Closed = WholeFileCloseDurableClosed, true
	return result, nil
}

// createDataWithLeasePrepare consumes the optional fused create/prepare
// response. eligible=false means the server returned its explicit pre-mutation
// fallback and the caller may safely use the original two requests. Once
// eligible=true, a transport or malformed response is never followed by a
// second create; any returned handle remains available for Close.
func (c *Client) createDataWithLeasePrepare(ctx context.Context, parent uint64, name, namespaceID string, body []byte) (*File, reply, bool, error) {
	size := int64(len(body))
	hash := chunk.Hash(body)
	descriptor, descriptorErr := clusterdata.NewScopedDescriptor(namespaceID, hash, size, "raw", body)
	if descriptorErr != nil {
		return nil, reply{}, false, descriptorErr
	}
	r, generation, err := c.callGeneration(ctx, "direct.create_data_with_lease_begin_prepare", request{Parent: parent, Name: name, Size: size, Offset: 0, GrantFormat: directGrantFormat, Descriptor: &descriptor, Reference: toWire(chunk.Ref{Hash: hash, RawSize: size, StoredSize: size, Codec: "raw"})})
	if err == nil && r.CreateLeaseStatus == createLeaseFallback {
		if r.Handle != "" || r.Direct != nil || r.CreateDirect != nil || r.Entry.Inode != 0 || r.Object != nil {
			return nil, r, true, errors.New("fused create fallback retained ownership")
		}
		return nil, r, false, nil
	}
	if r.Handle == "" || r.Entry.Inode == 0 || r.Entry.Size != size {
		return nil, r, true, errors.Join(err, errors.New("fused create returned no usable handle"))
	}
	file := &File{client: c, id: r.Handle, inode: r.Entry.Inode, generation: generation, entry: r.Entry}
	createPlan := r.CreateDirect
	if createPlan == nil {
		createPlan = r.Direct
	}
	if createPlan == nil || createPlan.ID == "" || createPlan.Size != size || createPlan.Index != 0 ||
		createPlan.Ref.Hash != "" || r.CreateLeaseStatus != "" || !time.Now().Before(createPlan.Expires) {
		return file, r, true, errors.Join(err, errors.New("fused create returned an invalid lease plan"))
	}
	plan := *createPlan
	file.createPlan = &plan
	if err != nil {
		return file, r, true, err
	}
	switch r.BeginPrepareStatus {
	case beginPreparePrepared:
		if r.Direct == nil || r.Object == nil || !validWholeFileCreatePlan(plan, *r.Direct, size) {
			if r.Direct != nil && r.Direct.ID != "" {
				file.abortDirect(r.Direct.ID)
			}
			return file, r, true, errors.New("fused create/prepare plan changed")
		}
		if r.Object.ID == "" || r.Object.Ref.Hash != hash || r.Object.Ref.RawSize != size || r.Object.Ref.Codec != "raw" {
			file.abortDirect(r.Direct.ID)
			return file, r, true, errors.New("fused prepare returned an invalid object")
		}
	case beginPrepareFallback, beginPrepareBusy:
		if r.Object != nil {
			return file, r, true, errors.New("fused non-prepared response retained an object")
		}
		// The create is durable. The caller keeps this exact handle and retries
		// only begin/prepare; create_data_with_lease is never sent again.
	default:
		return file, r, true, errors.New("fused create/prepare returned no status")
	}
	return file, r, true, nil
}

func validWholeFileCreatePlan(created, prepared directPlan, size int64) bool {
	return created.ID != "" && prepared.ID == created.ID && prepared.LeaseEpoch == created.LeaseEpoch &&
		prepared.LeaseFence == created.LeaseFence && prepared.Version == created.Version &&
		prepared.Size == size && created.Size == size && prepared.Index == 0 && created.Index == 0 &&
		prepared.Ref.ref() == (chunk.Ref{}) && created.Ref.ref() == (chunk.Ref{}) &&
		time.Now().Before(prepared.Expires)
}

func (c *Client) createDataWriteCloseFallback(ctx context.Context, parent uint64, name string, body []byte) (WholeFileCloseResult, error) {
	done := c.metadataCache.beginMutation()
	defer done()
	created, err := c.CreateDataWithLease(ctx, parent, name, int64(len(body)))
	if err != nil {
		return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, err
	}
	file, ok := created.(*File)
	if !ok || file == nil {
		_ = created.Close(ctx)
		return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, errors.New("whole-file fallback returned an unknown handle")
	}
	result := WholeFileCloseResult{Entry: file.Entry(), File: file, Path: WholeFileClosePathOrdinaryFallback, Outcome: WholeFileCloseUnknown}
	result.Outcome, err = writeSyncClose(ctx, file, body)
	result.Closed = err == nil && result.Outcome == WholeFileCloseDurableClosed
	return result, err
}

func writeSyncClose(ctx context.Context, file *File, body []byte) (WholeFileCloseOutcome, error) {
	if n, err := file.WriteAt(ctx, body, 0); err != nil {
		return WholeFileCloseUnknown, err
	} else if n != len(body) {
		return WholeFileCloseUnknown, errors.New("short whole-file fallback write")
	}
	if err := file.Sync(ctx, true); err != nil {
		return WholeFileCloseUnknown, err
	}
	if err := file.Close(ctx); err != nil {
		// The ordinary create/write boundary has already published and synced
		// the content. Only the per-handle close remains uncertain.
		return WholeFileCloseMappingCommittedClosePending, err
	}
	return WholeFileCloseDurableClosed, nil
}
