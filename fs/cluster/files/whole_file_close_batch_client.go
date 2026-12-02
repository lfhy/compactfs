package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"syscall"

	"github.com/lfhy/compactfs/fs/chunk"
)

// WholeFileWriteItem is one new fixed/raw file in a bounded whole-file batch.
// Names must be unique within the request and every body must fit one fixed
// window (MaxIO and the volume chunk size).
type WholeFileWriteItem struct {
	Name string
	Body []byte
}

const maxWholeFileWriteBatch = 8

// HasWholeFileCloseBatch reports whether this session's immutable capability
// set permits the optional K-file final publication request.
func (c *Client) HasWholeFileCloseBatch() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.hasWholeFileCloseBatchLocked(c.info)
}

func (c *Client) hasWholeFileCloseBatchLocked(info VolumeInfo) bool {
	return info.WholeFileCloseBatch && c.hasWholeFileCloseLocked(info)
}

// CreateDataWriteCloseBatch creates and writes K new files while sharing two
// ordered Authority ranges: one namespace-create + writerlease batch, and one
// placement + namespace mapping batch for the final publication. Each file
// still performs its own begin/prepare control request, three RF3 PUTs and
// fresh core Sync/Close after the shared final range. A server without the
// capability falls back before any mutation to per-file CreateDataWriteClose.
//
// A transport or malformed response for the final range is never replayed. The
// returned files remain caller-owned unless Closed is true.
func (c *Client) CreateDataWriteCloseBatch(ctx context.Context, parent uint64, items []WholeFileWriteItem) ([]WholeFileCloseResult, error) {
	results := make([]WholeFileCloseResult, len(items))
	if c == nil {
		return results, syscall.EINVAL
	}
	if len(items) < 1 || len(items) > maxWholeFileWriteBatch {
		return results, syscall.EINVAL
	}
	c.connectionMu.RLock()
	info := c.info
	capable := c.hasWholeFileCloseBatchLocked(info)
	c.connectionMu.RUnlock()
	limit := min(int(info.Format.ChunkSize), info.MaxIO)
	names := make(map[string]struct{}, len(items))
	for index, item := range items {
		if item.Name == "" || len(item.Body) < 1 || len(item.Body) > limit {
			return results, syscall.EINVAL
		}
		if _, duplicate := names[item.Name]; duplicate {
			return results, syscall.EEXIST
		}
		names[item.Name] = struct{}{}
		results[index].Outcome = WholeFileCloseUnknown
	}
	if !capable {
		var errs []error
		for index, item := range items {
			result, err := c.CreateDataWriteClose(ctx, parent, item.Name, item.Body)
			results[index] = result
			if err != nil {
				errs = append(errs, fmt.Errorf("whole-file item %d %q: %w", index, item.Name, err))
				if !wholeFileBatchFallbackMayContinue(err) {
					break
				}
			}
		}
		return results, errors.Join(errs...)
	}

	createItems := make([]CreateBatchItem, len(items))
	for index, item := range items {
		createItems[index] = CreateBatchItem{Name: item.Name, Size: int64(len(item.Body))}
	}
	created, err := c.CreateDataWithLeaseBatch(ctx, parent, createItems)
	if err != nil {
		return results, err
	}
	files := make([]*File, len(items))
	for index, file := range created {
		typed, ok := file.(*File)
		if !ok || typed == nil {
			_ = file.Close(ctx)
			return results, errors.New("whole-file batch returned an unknown handle")
		}
		files[index] = typed
		results[index] = WholeFileCloseResult{Entry: typed.Entry(), File: typed, Path: WholeFileClosePathCombined, Outcome: WholeFileCloseUnknown}
		if !typed.HasFirstWriteLease() {
			result := results[index]
			result.Path = WholeFileClosePathCreateLeaseFallback
			result.Outcome, err = writeSyncClose(ctx, typed, items[index].Body)
			result.Closed = err == nil && result.Outcome == WholeFileCloseDurableClosed
			results[index] = result
			if err != nil {
				return results, fmt.Errorf("whole-file item %d %q: %w", index, items[index].Name, err)
			}
		}
	}

	leased := make([]int, 0, len(items))
	for index, file := range files {
		if file != nil && file.HasFirstWriteLease() {
			leased = append(leased, index)
		}
	}
	for _, index := range leased {
		files[index].writeMu.Lock()
	}
	defer func() {
		for index := len(leased) - 1; index >= 0; index-- {
			files[leased[index]].writeMu.Unlock()
		}
	}()
	requests := make([]publishCloseBatchItemRequest, 0, len(leased))
	expectedGeneration := uint64(0)
	haveGeneration := false
	for _, index := range leased {
		item := items[index]
		file := files[index]
		if !haveGeneration {
			expectedGeneration = file.generation
			haveGeneration = true
		} else if file.generation != expectedGeneration {
			return results, syscall.ESTALE
		}
		if err := ctx.Err(); err != nil {
			return results, err
		}
		createPlan := file.createPlan
		if createPlan == nil {
			return results, errors.New("whole-file batch lost its create lease plan")
		}
		prepared, prepErr := file.beginPrepare(ctx, item.Body)
		if prepErr != nil {
			return results, prepErr
		}
		if prepared.BeginPrepareStatus != beginPreparePrepared || prepared.Direct == nil || prepared.Object == nil {
			return results, errors.New("whole-file batch first-window preparation was unavailable")
		}
		plan := *prepared.Direct
		if !validWholeFileCreatePlan(*createPlan, plan, int64(len(item.Body))) {
			file.abortDirect(plan.ID)
			return results, errors.New("whole-file batch create lease identity changed")
		}
		object := *prepared.Object
		if object.Existing {
			file.abortDirect(plan.ID)
			return results, syscall.EAGAIN
		}
		object, receipts, uploadErr := file.uploadPreparedObject(ctx, &plan, item.Body, object)
		if uploadErr != nil {
			file.abortDirect(plan.ID)
			return results, uploadErr
		}
		plan, uploadErr = file.renewDirectIfNeeded(ctx, plan)
		if uploadErr != nil {
			return results, uploadErr
		}
		if plan.Ref.ref() != (chunk.Ref{}) {
			return results, errors.New("whole-file batch plan retained a content reference")
		}
		requests = append(requests, publishCloseBatchItemRequest{Handle: file.id, Lease: plan.ID, ObjectID: object.ID, Receipts: receipts})
	}
	if len(requests) == 0 {
		return results, nil
	}
	ack, err := c.publishCloseBatchCall(ctx, requests, expectedGeneration)
	if err != nil {
		for _, index := range leased {
			results[index].Outcome = WholeFileCloseUnknown
		}
		return results, err
	}
	var errs []error
	for requestIndex, itemResult := range ack.Items {
		index := leased[requestIndex]
		result := &results[index]
		file := files[index]
		if itemResult.Object != nil {
			result.Object = &WholeFileCloseObject{ID: itemResult.Object.ID, Ref: itemResult.Object.Ref.ref()}
		}
		switch itemResult.Status {
		case wholeFileDurableClosed:
			hash := chunk.Hash(items[index].Body)
			if itemResult.Object == nil || itemResult.Object.ID != requests[requestIndex].ObjectID || !itemResult.Object.Existing {
				result.Outcome = WholeFileCloseUnknown
				errs = append(errs, fmt.Errorf("whole-file item %d did not confirm the object", index))
				continue
			}
			if _, canonicalErr := checkedCanonical(itemResult.Object.Ref.ref(), hash, int64(len(items[index].Body))); canonicalErr != nil {
				result.Outcome = WholeFileCloseUnknown
				errs = append(errs, canonicalErr)
				continue
			}
			file.mu.Lock()
			file.closed = true
			file.createPlan = nil
			file.mu.Unlock()
			result.Outcome, result.Closed = WholeFileCloseDurableClosed, true
		case wholeFileMappingCommittedClosePending:
			result.Outcome = WholeFileCloseMappingCommittedClosePending
			errs = append(errs, fmt.Errorf("whole-file item %d mapping committed, close pending: %s", index, itemResult.Message))
		case wholeFileRejected:
			result.Outcome = WholeFileCloseRejected
			errs = append(errs, fmt.Errorf("whole-file item %d rejected: errno=%d %s", index, itemResult.Errno, itemResult.Message))
		default:
			result.Outcome = WholeFileCloseUnknown
			errs = append(errs, fmt.Errorf("whole-file item %d outcome unknown: %s", index, itemResult.Message))
		}
	}
	return results, errors.Join(errs...)
}

func wholeFileBatchFallbackMayContinue(err error) bool {
	if err == nil {
		return true
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.EEXIST, syscall.ENOENT, syscall.ENOTDIR, syscall.EISDIR,
			syscall.ENOTEMPTY, syscall.ENAMETOOLONG, syscall.EOPNOTSUPP, syscall.ERANGE,
			syscall.ELOOP, syscall.ENOSPC:
			return true
		}
	}
	return false
}

func (c *Client) publishCloseBatchCall(ctx context.Context, items []publishCloseBatchItemRequest, expectedGeneration uint64) (publishCloseBatchReply, error) {
	done := c.metadataCache.beginMutation()
	defer done()
	c.connectionMu.RLock()
	if c.generation != expectedGeneration || c.rpc == nil || c.session == "" {
		c.connectionMu.RUnlock()
		return publishCloseBatchReply{}, syscall.ESTALE
	}
	rpc, session := c.rpc, c.session
	wire := publishCloseBatchRequest{Session: session, Items: items}
	var raw json.RawMessage
	err := callResult(ctx, rpc, publishCloseBatchMethod, wire, &raw)
	c.connectionMu.RUnlock()
	if err != nil {
		c.metadataCache.controlError(err)
		return publishCloseBatchReply{}, err
	}
	reply, err := decodePublishCloseBatchReply(raw)
	if err == nil && len(reply.Items) != len(items) {
		err = errors.New("whole-file batch reply has an unexpected item count")
	}
	c.metadataCache.controlError(err)
	if err != nil {
		return publishCloseBatchReply{}, fmt.Errorf("%s: %w", publishCloseBatchMethod, err)
	}
	return reply, nil
}
