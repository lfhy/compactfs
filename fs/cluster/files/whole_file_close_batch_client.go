package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
)

// WholeFileWriteItem is one new fixed/raw file in a bounded whole-file batch.
// Names must be unique within the request and every body must fit one fixed
// window (MaxIO and the volume chunk size).
type WholeFileWriteItem struct {
	Parent uint64
	Name   string
	Body   []byte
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

// HasWholeFileCloseMultiParentBatch reports whether the current session can
// send one K-file final batch whose creates span multiple directories.
func (c *Client) HasWholeFileCloseMultiParentBatch() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.hasWholeFileCloseMultiParentBatchLocked(c.info)
}

// HasWholeFileBeginPrepareBatch reports the immutable optional control-fusion
// capability used by CreateDataWriteCloseBatch. It never proves that a later
// request succeeded; replies remain authoritative.
func (c *Client) HasWholeFileBeginPrepareBatch() bool {
	if c == nil {
		return false
	}
	c.connectionMu.RLock()
	defer c.connectionMu.RUnlock()
	return c.hasWholeFileBeginPrepareBatchLocked(c.info)
}

func (c *Client) hasWholeFileCloseBatchLocked(info VolumeInfo) bool {
	return info.WholeFileCloseBatch && c.hasWholeFileCloseLocked(info)
}

func (c *Client) hasWholeFileCloseMultiParentBatchLocked(info VolumeInfo) bool {
	return info.CreateWithLeaseMultiParentBatch && c.hasWholeFileCloseBatchLocked(info)
}

func (c *Client) hasWholeFileBeginPrepareBatchLocked(info VolumeInfo) bool {
	return info.BeginPrepareBatch && c.hasWholeFileCloseBatchLocked(info)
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
	return c.createDataWriteCloseBatch(ctx, parent, items, false)
}

// CreateDataWriteCloseBatchMultiParent is the multi-directory form of
// CreateDataWriteCloseBatch. Each item must carry a non-zero Parent.
func (c *Client) CreateDataWriteCloseBatchMultiParent(ctx context.Context, items []WholeFileWriteItem) ([]WholeFileCloseResult, error) {
	return c.createDataWriteCloseBatch(ctx, 0, items, true)
}

func (c *Client) createDataWriteCloseBatch(ctx context.Context, parent uint64, items []WholeFileWriteItem, multiParent bool) ([]WholeFileCloseResult, error) {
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
	if multiParent {
		capable = c.hasWholeFileCloseMultiParentBatchLocked(info)
	}
	prepareBatchCapable := c.hasWholeFileBeginPrepareBatchLocked(info)
	c.connectionMu.RUnlock()
	limit := min(int(info.Format.ChunkSize), info.MaxIO)
	namesByParent := make(map[uint64]map[string]struct{})
	for index, item := range items {
		results[index].Outcome = WholeFileCloseUnknown
		itemParent := parent
		if multiParent {
			if item.Parent == 0 {
				return results, syscall.EINVAL
			}
			itemParent = item.Parent
		} else if item.Parent != 0 && item.Parent != parent {
			return results, syscall.EINVAL
		}
		item.Parent = itemParent
		items[index] = item
		if item.Name == "" || len(item.Body) < 1 || len(item.Body) > limit {
			return results, syscall.EINVAL
		}
		names := namesByParent[itemParent]
		if names == nil {
			names = make(map[string]struct{})
			namesByParent[itemParent] = names
		}
		if _, duplicate := names[item.Name]; duplicate {
			return results, syscall.EEXIST
		}
		names[item.Name] = struct{}{}
	}
	if !capable {
		var errs []error
		for index, item := range items {
			result, err := c.CreateDataWriteClose(ctx, item.Parent, item.Name, item.Body)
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
		createItems[index] = CreateBatchItem{Parent: item.Parent, Name: item.Name, Size: int64(len(item.Body))}
	}
	var created []core.DataFile
	var err error
	if multiParent {
		created, err = c.CreateDataWithLeaseBatchMultiParent(ctx, createItems)
	} else {
		created, err = c.CreateDataWithLeaseBatch(ctx, parent, createItems)
	}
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
	if len(leased) == 0 {
		return results, nil
	}
	defer func() {
		for index := len(leased) - 1; index >= 0; index-- {
			files[leased[index]].writeMu.Unlock()
		}
	}()
	requests := make([]publishCloseBatchItemRequest, len(leased))
	plans := make([]string, len(leased))
	preparedBatch := make([]reply, len(leased))
	expectedGeneration := uint64(0)
	haveGeneration := false
	for _, index := range leased {
		file := files[index]
		if !haveGeneration {
			expectedGeneration = file.generation
			haveGeneration = true
		} else if file.generation != expectedGeneration {
			return results, syscall.ESTALE
		}
	}
	// Prepare and upload the K independent files concurrently. Each file still
	// owns a distinct Handle, writeMu, lease and RF3 object; the three replica
	// PUTs inside uploadPreparedObject are already parallel. The final combined
	// Authority range remains one ordered request after every item succeeds.
	prepareCtx, cancelPrepare := context.WithCancel(ctx)
	defer cancelPrepare()
	if prepareBatchCapable {
		beginItems := make([]directBeginPrepareBatchItem, len(leased))
		for position, index := range leased {
			beginItems[position], err = files[index].beginPrepareRequest(items[index].Body)
			if err != nil {
				return results, err
			}
		}
		batchReply, batchErr := c.directBeginPrepareBatchRetry(ctx, beginItems, expectedGeneration)
		if batchErr != nil {
			for _, index := range leased {
				results[index].Outcome = WholeFileCloseUnknown
			}
			return results, batchErr
		}
		allFallback := true
		for position, itemReply := range batchReply.Items {
			if itemReply.Status == beginPrepareFallback && itemReply.Errno == 0 && itemReply.Direct == nil && itemReply.Object == nil {
				continue
			}
			allFallback = false
			if itemReply.Direct != nil && itemReply.Direct.ID != "" {
				plans[position] = itemReply.Direct.ID
			}
			prepared, prepareErr := validateDirectBeginPrepareBatchReply(beginItems[position], itemReply)
			if prepareErr != nil {
				for abortPosition, planID := range plans {
					if planID != "" {
						files[leased[abortPosition]].abortDirect(planID)
					}
				}
				for _, index := range leased {
					results[index].Outcome = WholeFileCloseUnknown
				}
				return results, prepareErr
			}
			preparedBatch[position] = prepared
		}
		if allFallback {
			prepareBatchCapable = false
		} else {
			for position, prepared := range preparedBatch {
				if prepared.BeginPrepareStatus != beginPreparePrepared {
					for abortPosition, planID := range plans {
						if planID != "" {
							files[leased[abortPosition]].abortDirect(planID)
						}
					}
					for _, index := range leased {
						results[index].Outcome = WholeFileCloseUnknown
					}
					return results, fmt.Errorf("whole-file batch item %d did not prepare (status=%s errno=%d)", leased[position], prepared.BeginPrepareStatus, prepared.Errno)
				}
			}
		}
	}
	var prepareWG sync.WaitGroup
	var firstErr error
	var firstOnce sync.Once
	fail := func(err error) {
		if err == nil {
			err = errors.New("whole-file batch preparation failed")
		}
		firstOnce.Do(func() {
			firstErr = err
			cancelPrepare()
		})
	}
	for position, index := range leased {
		prepareWG.Add(1)
		go func(position, index int) {
			defer prepareWG.Done()
			item := items[index]
			file := files[index]
			if err := prepareCtx.Err(); err != nil {
				fail(err)
				return
			}
			createPlan := file.createPlan
			if createPlan == nil {
				fail(errors.New("whole-file batch lost its create lease plan"))
				return
			}
			var prepared reply
			if prepareBatchCapable {
				prepared = preparedBatch[position]
			} else {
				var prepErr error
				prepared, prepErr = file.beginPrepare(prepareCtx, item.Body)
				if prepErr != nil {
					fail(prepErr)
					return
				}
			}
			if prepared.BeginPrepareStatus != beginPreparePrepared || prepared.Direct == nil || prepared.Object == nil {
				fail(errors.New("whole-file batch first-window preparation was unavailable"))
				return
			}
			plan := *prepared.Direct
			plans[position] = plan.ID
			if !validWholeFileCreatePlan(*createPlan, plan, int64(len(item.Body))) {
				fail(errors.New("whole-file batch create lease identity changed"))
				return
			}
			object := *prepared.Object
			if object.Existing {
				fail(syscall.EAGAIN)
				return
			}
			object, receipts, uploadErr := file.uploadPreparedObject(prepareCtx, &plan, item.Body, object)
			if uploadErr != nil {
				fail(uploadErr)
				return
			}
			plan, uploadErr = file.renewDirectIfNeeded(prepareCtx, plan)
			if uploadErr != nil {
				fail(uploadErr)
				return
			}
			if plan.Ref.ref() != (chunk.Ref{}) {
				fail(errors.New("whole-file batch plan retained a content reference"))
				return
			}
			requests[position] = publishCloseBatchItemRequest{Handle: file.id, Lease: plan.ID, ObjectID: object.ID, Receipts: receipts}
		}(position, index)
	}
	prepareWG.Wait()
	if firstErr != nil {
		for position, index := range leased {
			if plans[position] != "" {
				files[index].abortDirect(plans[position])
			}
		}
		for _, index := range leased {
			results[index].Outcome = WholeFileCloseUnknown
		}
		return results, firstErr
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

// directBeginPrepareBatchRetry retries only a complete explicit busy reply.
// The server returns busy before acquiring any lease, so this is the same
// bounded pre-Acquire retry permitted by scalar beginPrepare. A partial reply,
// fallback, transport error or malformed response remains single-shot: it may
// already own an item-level plan and is never replayed here.
func (c *Client) directBeginPrepareBatchRetry(ctx context.Context, items []directBeginPrepareBatchItem, expectedGeneration uint64) (directBeginPrepareBatchReply, error) {
	deadline := time.NewTimer(2 * time.Minute)
	defer deadline.Stop()
	for {
		reply, err := c.directBeginPrepareBatchCall(ctx, items, expectedGeneration)
		if err != nil || !directBeginPrepareBatchAllBusy(reply, len(items)) {
			return reply, err
		}
		retry := time.NewTimer(2 * time.Millisecond)
		select {
		case <-ctx.Done():
			retry.Stop()
			return directBeginPrepareBatchReply{}, ctx.Err()
		case <-deadline.C:
			retry.Stop()
			return directBeginPrepareBatchReply{}, syscall.EAGAIN
		case <-retry.C:
		}
	}
}

func directBeginPrepareBatchAllBusy(reply directBeginPrepareBatchReply, count int) bool {
	if count < 1 || len(reply.Items) != count {
		return false
	}
	for _, item := range reply.Items {
		if item.Status != beginPrepareBusy || item.Errno != 0 || item.Direct != nil || item.Object != nil {
			return false
		}
	}
	return true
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

func validateDirectBeginPrepareBatchReply(item directBeginPrepareBatchItem, r directBeginPrepareBatchItemReply) (reply, error) {
	if r.Status != beginPreparePrepared {
		if r.Status == beginPrepareFallback || r.Status == beginPrepareBusy {
			if r.Direct != nil || r.Object != nil || r.Errno != 0 {
				return reply{}, errors.New("allocated combined batch fallback plan")
			}
			return reply{BeginPrepareStatus: r.Status}, nil
		}
		if r.Errno != 0 {
			return reply{}, fmt.Errorf("direct.begin_prepare_batch item: %w", syscall.Errno(r.Errno))
		}
		return reply{}, errors.New("missing combined batch upload status")
	}
	hash := item.Reference.Ref.Hash
	if r.Errno != 0 || r.Direct == nil || r.Object == nil || r.Direct.ID == "" || r.Object.ID == "" ||
		r.Direct.Index != 0 || r.Direct.Size < 0 || r.Direct.Size > item.Size ||
		r.Object.Ref.Hash != hash || r.Object.Ref.RawSize != item.Size {
		return reply{}, errors.New("invalid combined batch upload plan")
	}
	return reply{BeginPrepareStatus: beginPreparePrepared, Direct: r.Direct, Object: r.Object}, nil
}
