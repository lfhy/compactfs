package files

import (
	"context"
	"errors"
	"fmt"
	"sort"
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
)

const publishCloseBatchMethod = "direct.publish_commit_close_batch"

// wholeFileCloseBatchEnabled advertises the optional K-file final request only
// when the create batch, whole-file close and placement batch prerequisites all
// exist. Every item still revalidates its own exact lease, object and receipts.
func (s *Server) wholeFileCloseBatchEnabled() bool {
	return s != nil && s.wholeFileCloseEnabled() && s.createWithLeaseBatchEnabled() &&
		s.cfg.Store != nil && s.cfg.Store.SupportsPublishBatch()
}

type publishCommitBatchItem struct {
	file     preparedDirectFile
	lease    *writeLease
	object   *preparedObject
	receipts []clusterdata.Receipt
}

// publishCloseBatchInput carries the exact caller-owned identity for one final
// publication. The public single-session batch repeats Session/Principal for
// each item; the optional scalar scheduler can group several independently
// authenticated sessions without ever deriving one item's ownership from
// another item.
type publishCloseBatchInput struct {
	Principal cluster.Principal
	Session   string
	Item      publishCloseBatchItemRequest
}

// handlePublishCommitCloseBatch publishes K already-prepared new objects and
// their K namespace mappings in one ordered placement+namespace range, then
// closes the K exact handles. All K files have distinct inodes and were created
// by one bounded create batch; the method never accepts a canonical hit or a
// partially published object. A definite validation failure occurs before any
// proposal and creates no mapping. An unknown range outcome enters the sticky
// namespace recovery barrier and never returns durable_closed.
func (s *Server) handlePublishCommitCloseBatch(ctx context.Context, p cluster.Principal, q request) (any, error) {
	items := q.BatchClose
	if !s.wholeFileCloseBatchEnabled() {
		return publishCloseBatchFailure(items, syscall.ENOSYS), nil
	}
	if len(items) < 1 || len(items) > maxCreateBatchItems {
		return publishCloseBatchFailure(items, syscall.EINVAL), nil
	}
	inputs := make([]publishCloseBatchInput, len(items))
	for index, item := range items {
		inputs[index] = publishCloseBatchInput{Principal: p, Session: q.Session, Item: item}
	}
	return s.handlePublishCommitCloseInputs(ctx, inputs)
}

// handlePublishCommitCloseInputs is the common ordered publication engine. It
// accepts at most one independently authenticated input per handle. All
// identity checks happen before publication; every item keeps its own lease,
// object, receipts and close outcome even though the durable mapping range is
// shared.
func (s *Server) handlePublishCommitCloseInputs(ctx context.Context, inputs []publishCloseBatchInput) (result any, resultErr error) {
	if !s.wholeFileCloseBatchEnabled() {
		return publishCloseBatchInputFailure(inputs, syscall.ENOSYS), nil
	}
	if len(inputs) < 1 || len(inputs) > maxCreateBatchItems {
		return publishCloseBatchInputFailure(inputs, syscall.EINVAL), nil
	}
	seenHandle := make(map[string]struct{}, len(inputs))
	seenLease := make(map[string]struct{}, len(inputs))
	for _, input := range inputs {
		item := input.Item
		if input.Principal.ID == "" || input.Session == "" || len(input.Session) > 128 ||
			item.Handle == "" || item.Lease == "" || item.ObjectID == "" ||
			len(item.Handle) > 128 || len(item.Lease) > 128 || len(item.ObjectID) > 128 {
			return publishCloseBatchInputFailure(inputs, syscall.EINVAL), nil
		}
		if _, duplicate := seenHandle[item.Handle]; duplicate {
			return publishCloseBatchInputFailure(inputs, syscall.EINVAL), nil
		}
		if _, duplicate := seenLease[item.Lease]; duplicate {
			return publishCloseBatchInputFailure(inputs, syscall.EINVAL), nil
		}
		seenHandle[item.Handle] = struct{}{}
		seenLease[item.Lease] = struct{}{}
	}
	// Bound how many whole-file final ranges may wait for Server.mu. This keeps
	// unrelated metadata/FUSE requests from queuing behind every concurrent
	// direct writer while preserving the same per-item validation, publication,
	// close and recovery decisions below.
	releaseFinal, err := s.acquireDirectFinal(ctx)
	if err != nil {
		return nil, err
	}
	defer releaseFinal()

	files := make([]*sharedFile, len(inputs))
	leases := make([]*writeLease, len(inputs))
	lockOrder := make([]*sharedFile, len(files))
	var tick *time.Ticker
	defer func() {
		if tick != nil {
			tick.Stop()
		}
	}()
	locked := 0
	for {
		s.mu.Lock()
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		if s.closed {
			s.mu.Unlock()
			return publishCloseBatchInputFailure(inputs, syscall.ESHUTDOWN), nil
		}
		if s.blockedByQuiesce(publishCloseBatchMethod, false) {
			s.mu.Unlock()
			return publishCloseBatchInputFailure(inputs, syscall.EBUSY), nil
		}
		identityErr := syscall.Errno(0)
		seenFile := make(map[*sharedFile]struct{}, len(inputs))
		locked = 0
		for index, input := range inputs {
			item := input.Item
			current, exists := s.sessions[input.Session]
			if !exists {
				identityErr = syscall.EBADF
				break
			}
			if current.principal != input.Principal.ID {
				identityErr = syscall.EACCES
				break
			}
			if current.closing {
				identityErr = syscall.EBADF
				break
			}
			h, ok := s.handles[item.Handle]
			if !ok {
				identityErr = syscall.EBADF
				break
			}
			if h.principal != input.Principal.ID {
				identityErr = syscall.EACCES
				break
			}
			if h.session != input.Session {
				identityErr = syscall.ESTALE
				break
			}
			l := s.leases[item.Lease]
			if l == nil {
				identityErr = syscall.ESTALE
				break
			}
			if l.handle != item.Handle || l.file != h.file {
				identityErr = syscall.ESTALE
				break
			}
			if l.session != input.Session {
				identityErr = syscall.EACCES
				break
			}
			if _, duplicate := seenFile[h.file]; duplicate {
				identityErr = syscall.EINVAL
				break
			}
			seenFile[h.file] = struct{}{}
			files[index], leases[index] = h.file, l
		}
		if identityErr != 0 {
			s.mu.Unlock()
			return publishCloseBatchInputFailure(inputs, identityErr), nil
		}
		for index, f := range files {
			lockOrder[index] = f
		}
		sort.Slice(lockOrder, func(i, j int) bool { return lockOrder[i].file.Inode() < lockOrder[j].file.Inode() })
		busy := false
		for _, f := range lockOrder {
			if !f.mu.TryLock() {
				busy = true
				break
			}
			locked++
		}
		if busy {
			for locked > 0 {
				locked--
				lockOrder[locked].mu.Unlock()
			}
			s.mu.Unlock()
			if tick == nil {
				tick = time.NewTicker(time.Millisecond)
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-tick.C:
			}
			continue
		}
		for index, input := range inputs {
			if refusal := s.validatePublishCloseBatchItem(leases[index], files[index], input.Item); refusal != 0 {
				for locked > 0 {
					locked--
					lockOrder[locked].mu.Unlock()
				}
				s.mu.Unlock()
				return publishCloseBatchInputFailure(inputs, refusal), nil
			}
		}
		for _, input := range inputs {
			s.touchSession(input.Session, input.Principal.ID)
		}
		if err := s.beginMutationLocked(); err != nil {
			for locked > 0 {
				locked--
				lockOrder[locked].mu.Unlock()
			}
			s.mu.Unlock()
			return publishCloseBatchInputFailure(inputs, failureErrno(err)), nil
		}
		break
	}
	counted := true
	defer func() {
		for index := len(lockOrder) - 1; index >= 0; index-- {
			lockOrder[index].mu.Unlock()
		}
		s.mu.Unlock()
		if counted {
			s.endMutation()
		}
	}()
	publicationStarted := false
	defer func() {
		if recovered := recover(); recovered != nil {
			if publicationStarted {
				s.enterCreateLeaseRecoveryLocked()
				answer := publishCloseBatchInputFailure(inputs, 0)
				for index := range answer.Items {
					entry := &answer.Items[index]
					entry.Status = wholeFileOutcomeUnknown
					entry.Message = fmt.Sprintf("whole-file final batch panic: %v", recovered)
				}
				result = answer
				resultErr = errors.Join(clustermeta.ErrIndeterminate, fmt.Errorf("whole-file final batch panic: %v", recovered))
			} else {
				result = publishCloseBatchInputFailure(inputs, syscall.EIO)
				resultErr = fmt.Errorf("whole-file final batch panic before publication: %v", recovered)
			}
		}
	}()

	objects := make([]*preparedObject, len(inputs))
	publishItems := make([]publishCommitBatchItem, len(inputs))
	for index, input := range inputs {
		item := input.Item
		l := leases[index]
		obj := l.objects[item.ObjectID]
		objects[index] = obj
		publishItems[index] = publishCommitBatchItem{
			file: files[index].file.(preparedDirectFile), lease: l, object: obj, receipts: item.Receipts,
		}
	}
	publicationStarted = true
	records, fusedRelease, err := s.publishCommitCombinedBatch(ctx, publishItems)
	if err != nil {
		status := wholeFileRejected
		if errors.Is(err, clustermeta.ErrIndeterminate) {
			s.enterCreateLeaseRecoveryLocked()
			status = wholeFileOutcomeUnknown
		}
		answer := publishCloseBatchInputFailure(inputs, failureErrno(s.leaseError(err)))
		for index := range answer.Items {
			answer.Items[index].Status = status
			answer.Items[index].Message = err.Error()
		}
		return answer, nil
	}
	if len(records) != len(inputs) {
		s.enterCreateLeaseRecoveryLocked()
		answer := publishCloseBatchInputFailure(inputs, 0)
		for index := range answer.Items {
			answer.Items[index].Status = wholeFileOutcomeUnknown
			answer.Items[index].Message = "whole-file final batch returned an unexpected record count"
		}
		return answer, errors.Join(clustermeta.ErrIndeterminate, errors.New("whole-file final batch returned an unexpected record count"))
	}
	answer := publishCloseBatchReply{Items: make([]publishCloseBatchItemResult, len(inputs))}
	for index, input := range inputs {
		item := input.Item
		obj := objects[index]
		ref := records[index].Reference()
		obj.ref, obj.published = ref, true
		if fusedRelease {
			s.dropLeaseCommitted(item.Lease)
		} else {
			s.dropLease(item.Lease)
		}
		committed := &directObject{ID: item.ObjectID, Ref: toWire(ref), Existing: true}
		answer.Items[index] = publishCloseBatchItemResult{Status: wholeFileDurableClosed, Object: committed}
		if closeErr := s.closeHandleLocked(ctx, request{Session: input.Session, Handle: item.Handle}, files[index], "file.close"); closeErr != nil {
			answer.Items[index].Status = wholeFileMappingCommittedClosePending
			answer.Items[index].Message = closeErr.Error()
			continue
		}
		s.rememberClosedHandleLocked(item.Handle, input.Principal.ID, input.Session)
	}
	return answer, nil
}

func (s *Server) validatePublishCloseBatchItem(l *writeLease, f *sharedFile, item publishCloseBatchItemRequest) syscall.Errno {
	if l == nil || f == nil || l.file != f || l.handle != item.Handle || !l.createFirst || l.append || !l.window ||
		l.plan.Index != 0 || l.end != l.plan.Size || l.plan.Ref.ref() != (chunk.Ref{}) ||
		len(l.objects) != 1 || l.pendingObjects != 0 || l.durable == nil {
		return syscall.ESTALE
	}
	if _, ok := f.file.(preparedDirectFile); !ok {
		return syscall.ENOSYS
	}
	obj := l.objects[item.ObjectID]
	if obj == nil {
		return syscall.EINVAL
	}
	descriptor := obj.prepared.Record.Descriptor
	if descriptor.Codec != "raw" || descriptor.NamespaceID != s.cfg.NamespaceID ||
		descriptor.RawSize != l.plan.Size || descriptor.RawSize != l.end ||
		descriptor.Validate(int64(s.cfg.FileSystem.ChunkSize())) != nil {
		return syscall.EINVAL
	}
	if obj.prepared.Existing {
		// The canonical-hit branch has its own ordinary commit path; keep this
		// optional batch strictly for new objects so one range can carry K
		// placement commands and K dependent mappings.
		return syscall.EAGAIN
	}
	if obj.published || len(item.Receipts) != clusterstore.Replicas {
		return syscall.EINVAL
	}
	return 0
}

// publishCommitCombinedBatch is the K-object form of publishCommitCombined.
// Placement emits one command per object; extend binds the K prepared namespace
// mappings to the exact following application sequences and publishes all of
// them after the single range succeeds. Any planning failure proposes nothing.
func (s *Server) publishCommitCombinedBatch(ctx context.Context, items []publishCommitBatchItem) ([]clusterstore.Record, bool, error) {
	if len(items) < 1 || len(items) > maxCreateBatchItems {
		return nil, false, syscall.EINVAL
	}
	if s.cfg.Store == nil || !s.cfg.Store.SupportsPublishBatch() {
		return nil, false, clusterstore.ErrPublishBatchUnsupported
	}
	publications := make([]clusterstore.Publication, len(items))
	canonicals := make([]chunk.Ref, len(items))
	targets := make([]core.ExternalDirectBatchItem, len(items))
	for index, item := range items {
		if err := s.verifyReceiptList(item.receipts); err != nil {
			return nil, false, err
		}
		obj := item.object
		if obj == nil || obj.published {
			return nil, false, syscall.EINVAL
		}
		descriptor := obj.prepared.Record.Descriptor
		key, _ := chunk.Key(descriptor.RawHash)
		canonical := obj.prepared.Record.Reference()
		existing, err := s.cfg.Store.Lookup(ctx, key)
		switch {
		case err == nil:
			if existing.Descriptor.RawHash != descriptor.RawHash || existing.Descriptor.RawSize != descriptor.RawSize {
				return nil, false, syscall.EIO
			}
			canonical = existing.Reference()
		case errors.Is(err, backend.ErrNotFound):
		default:
			return nil, false, err
		}
		canonicals[index] = canonical
		targets[index] = item.file.DirectBatchItem(item.lease.plan.Version, item.lease.plan.Size, item.lease.plan.Ref.ref(), item.lease.plan.Index, item.lease.window, item.lease.plan.Expires, s.leaseAdmission(item.lease))
		publications[index] = clusterstore.Publication{Prepared: obj.prepared, Receipts: item.receipts}
	}
	prepared, err := core.PrepareExternalDirectBatchAdmitted(ctx, targets)
	if err != nil {
		return nil, false, err
	}
	defer prepared.Abort()
	leases := make([]*writeLease, len(items))
	for index := range items {
		leases[index] = items[index].lease
	}
	releasePayloads, fusedRelease := s.fusedReleasePayloads(ctx, leases...)
	extend := func(call context.Context, got []clusterstore.Record, first uint64) (clusterstore.BatchDependency, error) {
		if len(got) != len(items) {
			return clusterstore.BatchDependency{}, errors.New("placement batch returned an unexpected record count")
		}
		refs := make([]chunk.Ref, len(items))
		for index, record := range got {
			ref := record.Reference()
			descriptor := items[index].object.prepared.Record.Descriptor
			if _, err := checkedCanonical(ref, descriptor.RawHash, descriptor.RawSize); err != nil {
				return clusterstore.BatchDependency{}, err
			}
			if ref != canonicals[index] {
				return clusterstore.BatchDependency{}, errors.New("placement batch selected an unexpected canonical reference")
			}
			refs[index] = ref
		}
		if err := prepared.BindWindows(call, refs, first); err != nil {
			return clusterstore.BatchDependency{}, err
		}
		commands := []clustermeta.DomainPayload{{Domain: "namespace", Payload: prepared.Payload()}}
		if fusedRelease {
			for _, payload := range releasePayloads {
				commands = append(commands, clustermeta.DomainPayload{Domain: writerlease.Domain, Payload: payload})
			}
		}
		return clusterstore.BatchDependency{
			Commands: commands,
			Publish:  func() error { return prepared.Publish(ctx, first) },
			PublishWithProof: func(proof *clustermeta.PostCommitProof) error {
				if proof == nil {
					return prepared.Publish(ctx, first)
				}
				return prepared.PublishCommitted(ctx, first, proof)
			},
			Abort: prepared.Abort,
		}, nil
	}
	var records []clusterstore.Record
	if s.cfg.Store.SupportsPublishBatchWithProof() {
		var proof *clustermeta.PostCommitProof
		records, proof, err = s.cfg.Store.PublishBatchWithProof(ctx, publications, extend)
		if proof != nil {
			defer proof.Revoke()
		}
	} else {
		records, err = s.cfg.Store.PublishBatchWith(ctx, publications, extend)
	}
	if err != nil {
		return nil, false, err
	}
	if len(records) != len(items) {
		return nil, false, errors.Join(clustermeta.ErrIndeterminate, errors.New("combined publication batch returned an unexpected record count"))
	}
	return records, fusedRelease, nil
}

func publishCloseBatchFailure(items []publishCloseBatchItemRequest, errno syscall.Errno) publishCloseBatchReply {
	reply := publishCloseBatchReply{Items: make([]publishCloseBatchItemResult, len(items))}
	for index := range reply.Items {
		reply.Items[index] = publishCloseBatchItemResult{Status: wholeFileRejected, Errno: uint32(errno)}
	}
	return reply
}

func publishCloseBatchInputFailure(inputs []publishCloseBatchInput, errno syscall.Errno) publishCloseBatchReply {
	reply := publishCloseBatchReply{Items: make([]publishCloseBatchItemResult, len(inputs))}
	for index := range reply.Items {
		reply.Items[index] = publishCloseBatchItemResult{Status: wholeFileRejected, Errno: uint32(errno)}
	}
	return reply
}

func failureErrno(err error) syscall.Errno {
	return syscall.Errno(failure(err).Errno)
}
