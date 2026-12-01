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
		info.PublishCommit && info.Format.Chunking == "fixed" && c.encoder != nil && c.encoder.Name() == "raw"
}

// CreateDataWriteClose creates one fixed/raw file and writes its complete first
// window. On a capable server the control path is create-with-lease ->
// begin-prepare -> three RF3 PUTs (zero for a canonical hit) -> one combined
// publish/mapping/fresh-Sync/Close request. Unsupported peers fall back before
// any mutation to the ordinary create/write/sync/close path.
//
// A final transport error means the outcome is unknown. The returned File must
// not be used to repeat the final request; callers may Close it to release the
// handle. A mapping can therefore already be durable even when this method does
// not report Closed.
func (c *Client) CreateDataWriteClose(ctx context.Context, parent uint64, name string, body []byte) (WholeFileCloseResult, error) {
	if c == nil {
		return WholeFileCloseResult{Outcome: WholeFileCloseRejected}, syscall.EINVAL
	}
	c.connectionMu.RLock()
	info := c.info
	capable := c.hasWholeFileCloseLocked(info)
	c.connectionMu.RUnlock()
	limit := min(int(info.Format.ChunkSize), info.MaxIO)
	if len(body) < 1 || len(body) > limit {
		return WholeFileCloseResult{Outcome: WholeFileCloseRejected}, syscall.EINVAL
	}
	if !capable {
		return c.createDataWriteCloseFallback(ctx, parent, name, body)
	}
	done := c.metadataCache.beginMutation()
	defer done()

	created, err := c.CreateDataWithLease(ctx, parent, name, int64(len(body)))
	if err != nil {
		return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, err
	}
	file, ok := created.(*File)
	if !ok || file == nil {
		_ = created.Close(ctx)
		return WholeFileCloseResult{Outcome: WholeFileCloseUnknown}, errors.New("whole-file create returned an unknown handle")
	}
	result := WholeFileCloseResult{Entry: file.Entry(), File: file, Outcome: WholeFileCloseUnknown}
	if !file.HasFirstWriteLease() {
		// The server proved before proposal that its optional create path was
		// unavailable and returned the ordinary create handle. Continue on that
		// already-created handle; never create a second name.
		result.Path = WholeFileClosePathCreateLeaseFallback
		result.Outcome, err = writeSyncClose(ctx, file, body)
		result.Closed = err == nil && result.Outcome == WholeFileCloseDurableClosed
		return result, err
	}
	result.Path = WholeFileClosePathCombined

	file.writeMu.Lock()
	defer file.writeMu.Unlock()
	createPlan := *file.createPlan
	prepared, err := file.beginPrepare(ctx, body)
	if err != nil {
		return result, err
	}
	if prepared.BeginPrepareStatus != beginPreparePrepared || prepared.Direct == nil || prepared.Object == nil {
		return result, errors.New("whole-file first-window preparation was unavailable")
	}
	plan := *prepared.Direct
	if !validWholeFileCreatePlan(createPlan, plan, int64(len(body))) {
		file.abortDirect(plan.ID)
		return result, errors.New("whole-file create lease identity changed")
	}
	hash := chunk.Hash(body)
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
