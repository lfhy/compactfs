package files

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type preparedCreateBatchAccess interface {
	PrepareCreateFileBatch(context.Context, uint64, []core.CreateFileBatchItem) (*core.PreparedCreateFileBatch, error)
}

type preparedCreateMultiParentBatchAccess interface {
	PrepareCreateFileBatchMultiParent(context.Context, []core.CreateFileBatchItem) (*core.PreparedCreateFileBatch, error)
}

type preparedWriterLeaseBatch interface {
	PrepareAcquireBatch(context.Context, []writerlease.Request) ([]*writerlease.PreparedAcquire, error)
}

// errCreateWithLeaseBatchFallback marks the two expected, pre-proposal
// planning refusals which the ordinary per-item path can recover: aggregate
// lease capacity and an item-specific active conflict. The Authority prepare
// callback runs before index allocation, so returning this sentinel proves no
// command entered the committer.
var errCreateWithLeaseBatchFallback = errors.New("create-with-lease batch planning fallback")

func (s *Server) createWithLeaseBatchEnabled() bool {
	if !s.createWithLeaseEnabled() {
		return false
	}
	_, ok := s.cfg.FileSystem.(preparedCreateBatchAccess)
	if !ok {
		return false
	}
	_, ok = s.cfg.Leases.(preparedWriterLeaseBatch)
	return ok
}

func (s *Server) createWithLeaseMultiParentBatchEnabled() bool {
	if !s.createWithLeaseBatchEnabled() {
		return false
	}
	_, ok := s.cfg.FileSystem.(preparedCreateMultiParentBatchAccess)
	return ok
}

type createBatchInstallState struct {
	f             *sharedFile
	inode         uint64
	handle        string
	sharedAdded   bool
	leaseAttached bool
	handleAdded   bool
	refAdded      bool
}

// rollbackCreateBatchInstall must run with Server.mu held. It reverses only
// ownership transferred by the current item. A panic between two map/field
// assignments therefore cannot release a lease still attached to a published
// handle or retain an installed handle after its lease is released.
func (s *Server) rollbackCreateBatchInstallLocked(states []createBatchInstallState, opened []core.DataFile) {
	for index := len(states) - 1; index >= 0; index-- {
		state := &states[index]
		if state.f == nil {
			continue
		}
		if state.handleAdded {
			if current, ok := s.handles[state.handle]; ok && current.file == state.f {
				delete(s.handles, state.handle)
			}
			state.handleAdded = false
		}
		if state.leaseAttached && state.f.createLease != nil && state.f.createLease.handle == state.handle {
			state.f.createLease = nil
			state.leaseAttached = false
		}
		if state.refAdded && state.f.refs > 0 {
			state.f.refs--
			state.refAdded = false
		}
		if state.sharedAdded && state.f.refs == 0 {
			if current := s.files[state.inode]; current == state.f {
				delete(s.files, state.inode)
			}
			if state.f.file != nil && index < len(opened) {
				opened[index] = state.f.file
				state.f.file = nil
			}
			state.sharedAdded = false
		}
	}
}

func (s *Server) releasePendingBatchHandles(count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pendingHandles -= count
}

func (s *Server) releasePendingBatchFiles(count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pendingFiles -= count
}

// handleCreateDataWithLeaseBatch commits one native namespace command for all
// K creates followed by K writerlease acquisitions at consecutive Authority
// sequences. It is optional and enabled only with the existing fixed/raw,
// no-history, durable-lease and first-window prerequisites.
func (s *Server) handleCreateDataWithLeaseBatch(ctx context.Context, p cluster.Principal, q request) (any, error) {
	return s.handleCreateDataWithLeaseBatchMode(ctx, p, q, false)
}

// handleCreateDataWithLeaseMultiParentBatch is the multi-directory form. The
// namespace command, inode range and durability boundary are identical to the
// same-parent batch; only each item's parent differs.
func (s *Server) handleCreateDataWithLeaseMultiParentBatch(ctx context.Context, p cluster.Principal, q request) (any, error) {
	return s.handleCreateDataWithLeaseBatchMode(ctx, p, q, true)
}

func (s *Server) handleCreateDataWithLeaseBatchMode(ctx context.Context, p cluster.Principal, q request, multiParent bool) (result any, resultErr error) {
	proposalPossible := false
	failClosed := false
	// Reserve the terminal panic policy before Gate admission or core
	// preparation. Resource defers registered later still run during unwinding,
	// while this outermost recovery prevents a panic before core Prepare from
	// escaping as an unclassified mutation outcome.
	defer func() {
		if recovered := recover(); recovered != nil {
			if proposalPossible {
				failClosed = true
			}
			result = nil
			resultErr = errors.Join(clustermeta.ErrIndeterminate, fmt.Errorf("create-with-lease batch panic: %v", recovered))
		}
	}()
	if multiParent {
		if !s.createWithLeaseMultiParentBatchEnabled() {
			return failure(syscall.ENOSYS), nil
		}
	} else if !s.createWithLeaseBatchEnabled() {
		return failure(syscall.ENOSYS), nil
	}
	if q.GrantFormat != directGrantFormat {
		return failure(syscall.EPROTONOSUPPORT), nil
	}
	if err := validateCreateBatchItemsForParents(q.Items, multiParent); err != nil {
		return failure(err), nil
	}
	cs := int64(s.cfg.FileSystem.ChunkSize())
	for _, item := range q.Items {
		if item.Size < 1 || item.Size > cs || item.Size > int64(s.cfg.MaxIO) {
			return reply{CreateBatchStatus: createLeaseFallback}, nil
		}
	}

	var prepare preparedCreateBatchAccess
	var prepareMulti preparedCreateMultiParentBatchAccess
	if multiParent {
		var ok bool
		prepareMulti, ok = s.cfg.FileSystem.(preparedCreateMultiParentBatchAccess)
		if !ok {
			return reply{CreateBatchStatus: createLeaseFallback}, nil
		}
	} else {
		var ok bool
		prepare, ok = s.cfg.FileSystem.(preparedCreateBatchAccess)
		if !ok {
			return reply{CreateBatchStatus: createLeaseFallback}, nil
		}
	}
	leases, ok := s.cfg.Leases.(preparedWriterLeaseBatch)
	if !ok {
		return reply{CreateBatchStatus: createLeaseFallback}, nil
	}

	count := len(q.Items)
	ids := make([]string, count)
	for index := range ids {
		id, err := cluster.NewSecret()
		if err != nil {
			return failure(err), nil
		}
		ids[index] = id
	}

	var closeTicket *sync.Mutex
	var reservationFailure reply
	var reservationError error
	fallback := false
	func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed {
			reservationFailure = failure(syscall.ESHUTDOWN)
			return
		}
		if s.blockedByQuiesce("create_data_with_lease_batch", q.ReadOnly) {
			reservationFailure = failure(syscall.EBUSY)
			return
		}
		current, exists := s.sessions[q.Session]
		if exists && current.principal != p.ID {
			reservationFailure = failure(syscall.EACCES)
			return
		}
		if exists && current.closing {
			reservationFailure = failure(syscall.EBADF)
			return
		}
		if !exists && len(s.sessions) >= s.cfg.MaxHandles {
			reservationFailure = failure(syscall.EMFILE)
			return
		}
		if len(s.handles)+len(s.references)+s.pendingHandles+count > s.cfg.MaxHandles ||
			len(s.files)+s.pendingFiles+count > s.cfg.MaxHandles {
			// The ordinary per-item client path can make progress in bounded
			// increments even when this optional all-or-none reservation cannot.
			fallback = true
			return
		}
		current = s.touchSession(q.Session, p.ID)
		ticket := current.closeMu
		if ticket == nil {
			// touchSession normally initializes this for every session. Keep
			// the transition explicit for sessions reconstructed by older or
			// test-only state so an idle session can never be mistaken for a
			// concurrent close.
			ticket = &sync.Mutex{}
			current.closeMu = ticket
			s.sessions[q.Session] = current
		}
		if !ticket.TryLock() {
			// A close attempt owns this session. Do not begin a range which
			// cannot establish its local installation ownership.
			fallback = true
			return
		}
		closeTicket = ticket
		if err := s.beginMutationLocked(); err != nil {
			ticket.Unlock()
			closeTicket = nil
			reservationError = err
			return
		}
		s.pendingHandles += count
		s.pendingFiles += count
	}()
	if fallback {
		return reply{CreateBatchStatus: createLeaseFallback}, nil
	}
	if reservationError != nil {
		return failure(reservationError), nil
	}
	if reservationFailure.Errno != 0 {
		return reservationFailure, nil
	}
	if closeTicket == nil {
		return failure(syscall.EIO), nil
	}

	// Keep session.close serialized until local handle installation has
	// transferred every durable name to a Files owner. The close ticket is
	// released only after all cleanup defers below have run.
	defer closeTicket.Unlock()
	defer s.endMutation()
	pending := true
	fileSlotsPending := true
	defer func() {
		if pending {
			s.releasePendingBatchHandles(count)
		}
		if fileSlotsPending {
			s.releasePendingBatchFiles(count)
		}
	}()

	cleanupReserved := 0
	// Register permit recovery immediately: generation admission or core
	// preparation may panic before the prepared-plan cleanup defer exists.
	defer func() {
		for cleanupReserved > 0 {
			<-s.cleanupSlots
			cleanupReserved--
		}
	}()
	if s.cleanupSlots != nil {
		for cleanupReserved < count {
			select {
			case s.cleanupSlots <- struct{}{}:
				cleanupReserved++
			default:
				s.flushLeaseCleanup()
				return reply{CreateBatchStatus: createLeaseFallback}, nil
			}
		}
	}

	if admit := s.cfg.EntryGateFold.CreateLeaseAdmission; admit != nil {
		if err := admit(ctx); err != nil {
			return failure(err), nil
		}
	}
	var err error
	var prepared *core.PreparedCreateFileBatch
	if multiParent {
		prepared, err = prepareMulti.PrepareCreateFileBatchMultiParent(ctx, createFileBatchItemsWithParents(q.Items))
	} else {
		prepared, err = prepare.PrepareCreateFileBatch(ctx, q.Parent, createFileBatchItems(q.Items))
	}
	if err != nil {
		return failure(err), nil
	}
	planTerminalized := false
	defer func() {
		if !planTerminalized {
			prepared.Abort()
		}
	}()
	entries := prepared.Entries()
	if len(entries) != count {
		return failure(syscall.EIO), nil
	}
	for index, entry := range entries {
		expectedParent := q.Parent
		if multiParent {
			expectedParent = q.Items[index].Parent
		}
		if entry.Inode == 0 || entry.Parent != expectedParent || entry.Name != q.Items[index].Name ||
			entry.Size != q.Items[index].Size || entry.Kind != meta.KindFile || len(entry.Chunks) != 0 {
			return failure(syscall.EIO), nil
		}
		if index > 0 && entry.Inode <= entries[index-1].Inode {
			return failure(syscall.EIO), nil
		}
	}

	published := false
	installComplete := false
	leaseDurable := false
	var acquired []*writerlease.PreparedAcquire
	opened := make([]core.DataFile, count)
	var unclaimed []core.DataFile
	installStates := make([]createBatchInstallState, count)
	released := make([]bool, count)
	defer func() {
		if recovered := recover(); recovered != nil {
			if proposalPossible {
				failClosed = true
				if acquired != nil {
					// The committer may have returned from a durable range and
					// then unwound. Without a result cut this is an unknown outcome,
					// so cleanup must cover every prepared lease conservatively.
					leaseDurable = true
				}
			}
			result = nil
			resultErr = errors.Join(clustermeta.ErrIndeterminate, fmt.Errorf("create-with-lease batch panic: %v", recovered))
		}
		// Release the core plan first. From Prepare onward it owns namespace
		// mutationMu and the topology/quota read gates; scalar paths take
		// Server.mu before entering mutationMu, so acquiring Server.mu first here
		// would establish the reverse lock order and can deadlock final close.
		if !published {
			if failClosed {
				prepared.AbandonIndeterminate()
			} else {
				prepared.Abort()
			}
		} else if failClosed {
			prepared.FailClosed()
		}
		planTerminalized = true
		if failClosed {
			s.enterCreateLeaseRecovery()
		}
		if !installComplete {
			func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				s.rollbackCreateBatchInstallLocked(installStates, opened)
			}()
		}
		if leaseDurable && !installComplete {
			for index, plan := range acquired {
				if plan == nil || released[index] || installStates[index].leaseAttached {
					continue
				}
				reserved := cleanupReserved > 0
				if reserved {
					cleanupReserved--
				}
				s.releaseDurableLeaseMode(plan.Record(), reserved, true)
				released[index] = true
			}
		}
		for _, file := range opened {
			cleanupOpenedData(ctx, file)
		}
		for _, file := range unclaimed {
			cleanupOpenedData(ctx, file)
		}
	}()

	var first uint64
	proposalPossible = true
	results, err := s.commitCreateLeaseBatch(ctx, func(call context.Context, sequence uint64) ([]clustermeta.DomainPayload, error) {
		if first != 0 || acquired != nil {
			return nil, errors.New("create-with-lease batch prepare called more than once")
		}
		if admit := s.cfg.EntryGateFold.CreateLeaseAdmission; admit != nil {
			if err := admit(call); err != nil {
				return nil, err
			}
		}
		first = sequence
		if err := prepared.Bind(sequence); err != nil {
			return nil, err
		}
		requests := make([]writerlease.Request, count)
		for index, item := range q.Items {
			requests[index] = writerlease.Request{
				NamespaceID: s.cfg.NamespaceID, FileID: entries[index].Inode, WriterID: p.ID,
				SessionID: q.Session, HandleID: ids[index], Start: 0, End: item.Size, Exclusive: true,
				TTL: s.writerLeaseTTL(),
			}
		}
		acquired, err = leases.PrepareAcquireBatch(call, requests)
		if err != nil {
			// Authority has not allocated a Raft index yet. Only the expected
			// aggregate-capacity and item-conflict refusals are recoverable
			// through the ordinary per-item path; internal planning errors stay
			// definite failures.
			if call.Err() != nil {
				return nil, call.Err()
			}
			if errors.Is(err, writerlease.ErrCapacity) || errors.Is(err, writerlease.ErrConflict) {
				return nil, errCreateWithLeaseBatchFallback
			}
			return nil, err
		}
		if len(acquired) != count {
			return nil, errors.New("prepared writerlease batch returned the wrong count")
		}
		payloads := make([]clustermeta.DomainPayload, 0, count+1)
		payloads = append(payloads, clustermeta.DomainPayload{Domain: "namespace", Payload: prepared.Payload()})
		for index, plan := range acquired {
			if err := plan.Bind(sequence + uint64(index) + 1); err != nil {
				return nil, err
			}
			payloads = append(payloads, clustermeta.DomainPayload{Domain: writerlease.Domain, Payload: plan.Payload()})
		}
		return payloads, nil
	})
	if err != nil {
		if len(results) == 0 && errors.Is(err, errCreateWithLeaseBatchFallback) {
			proposalPossible = false
			return reply{CreateBatchStatus: createLeaseFallback}, nil
		}
		if errors.Is(err, clustermeta.ErrIndeterminate) || len(results) != 0 {
			leaseDurable = acquired != nil
			failClosed = true
			return nil, errors.Join(clustermeta.ErrIndeterminate, err)
		}
		proposalPossible = false
		return failure(err), nil
	}
	leaseDurable = true
	if acquired == nil || first == 0 || len(results) != count+1 {
		failClosed = true
		return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("create-with-lease batch returned an incomplete ordered prefix"))
	}
	for index := range results {
		if results[index].Sequence != first+uint64(index) {
			failClosed = true
			return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("create-with-lease batch returned a non-contiguous sequence"))
		}
	}
	leaseIDs := make(map[string]struct{}, count)
	now := time.Now()
	createLeases := make([]*createWriteLease, count)
	response := make([]createBatchItemReply, count)
	for index, plan := range acquired {
		record := plan.Record()
		if record.ID == "" || record.Epoch == 0 || record.Fence == 0 || !record.Exclusive ||
			record.FileID != entries[index].Inode || record.NamespaceID != s.cfg.NamespaceID ||
			record.WriterID != p.ID || record.SessionID != q.Session || record.HandleID != ids[index] ||
			record.Start != 0 || record.End != q.Items[index].Size || !now.Before(record.Expires) {
			failClosed = true
			return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("create-with-lease batch record differs from its prepared command"))
		}
		if _, duplicate := leaseIDs[record.ID]; duplicate {
			failClosed = true
			return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("create-with-lease batch returned duplicate lease IDs"))
		}
		leaseIDs[record.ID] = struct{}{}
		direct := directPlan{
			GrantFormat: directGrantFormat, ID: record.ID, LeaseEpoch: record.Epoch,
			LeaseFence: record.Fence, Version: core.ExternalVersion(entries[index]), Size: entries[index].Size,
			Index: 0, Expires: record.Expires, RenewAfter: renewAfter(now, record.Expires),
		}
		if !now.Before(direct.RenewAfter) || !direct.RenewAfter.Before(direct.Expires) {
			failClosed = true
			return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("create-with-lease batch returned an invalid renewal deadline"))
		}
		cleanupSlot := cleanupReserved > 0
		createLeases[index] = &createWriteLease{record: record, plan: direct, session: q.Session, handle: ids[index], cleanupSlot: cleanupSlot}
		response[index] = createBatchItemReply{Handle: ids[index], Entry: stripEntry(entries[index]), Direct: direct, Sequence: first + uint64(index) + 1}
	}

	// Do not hold Server.mu across core Publish: the prepared namespace plan
	// already owns mutationMu and unrelated scalar paths acquire Server.mu before
	// entering the namespace. Session, handle and file capacity were reserved
	// before this point, so the following publication has no admission step
	// which can refuse after the durable name exists.
	createdFiles, err := prepared.Publish(first)
	if err != nil {
		failClosed = true
		return nil, errors.Join(clustermeta.ErrIndeterminate, fmt.Errorf("publish created namespace batch: %w", err))
	}
	published = true
	if len(createdFiles) != count {
		failClosed = true
		return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("publish created the wrong number of handles"))
	}
	unclaimed = make([]core.DataFile, count)
	for index, file := range createdFiles {
		unclaimed[index] = file
	}
	for {
		wait := false
		aborted := false
		func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			defer func() {
				if recovered := recover(); recovered != nil {
					s.rollbackCreateBatchInstallLocked(installStates, opened)
					panic(recovered)
				}
			}()
			if s.closed {
				aborted = true
				return
			}
			// A concurrent open can discover the newly visible inode before this
			// handler reacquires Server.mu. It cannot exhaust the reserved file or
			// handle budget. If its idle close is already in flight, wait without
			// failing the committed batch, then transfer all K owners together.
			for _, entry := range entries {
				if f := s.files[entry.Inode]; f != nil && (f.retiring || f.createLease != nil) {
					wait = true
					return
				}
			}
			for index, entry := range entries {
				f := s.files[entry.Inode]
				state := &installStates[index]
				if f == nil {
					f = &sharedFile{file: createdFiles[index]}
					unclaimed[index] = nil
					state.f, state.inode, state.handle = f, entry.Inode, ids[index]
					state.sharedAdded = true
					s.files[entry.Inode] = f
				} else {
					// A concurrent open already owns this newly visible inode. Its
					// DataFile remains the shared owner; the duplicate returned by
					// core Publish is closed after all ownership is transferred.
					opened[index] = createdFiles[index]
					unclaimed[index] = nil
					state.f, state.inode, state.handle = f, entry.Inode, ids[index]
				}
				state.leaseAttached = true
				f.createLease = createLeases[index]
				state.handleAdded = true
				s.handles[ids[index]] = remoteHandle{file: f, principal: p.ID, session: q.Session}
				f.refs++
				state.refAdded = true
			}
			// All three reservations transfer together under the same state
			// lock. The K cleanup permits now belong to K attached leases, the
			// K pending handles are real handles, and the K pending file slots
			// are either new shared files or joined pre-existing owners.
			cleanupReserved = 0
			s.pendingHandles -= count
			s.pendingFiles -= count
			pending = false
			fileSlotsPending = false
			installComplete = true
		}()
		if installComplete {
			break
		}
		if aborted {
			failClosed = true
			return nil, errors.Join(clustermeta.ErrIndeterminate, syscall.ESHUTDOWN)
		}
		if !wait {
			failClosed = true
			return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("create-with-lease batch local install made no progress"))
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			failClosed = true
			return nil, errors.Join(clustermeta.ErrIndeterminate, ctx.Err())
		case <-timer.C:
		}
	}
	for _, file := range opened {
		cleanupOpenedData(ctx, file)
	}
	return reply{CreateBatchSequence: first, CreateBatch: response}, nil
}

func createFileBatchItems(items []CreateBatchItem) []core.CreateFileBatchItem {
	result := make([]core.CreateFileBatchItem, len(items))
	for index, item := range items {
		result[index] = core.CreateFileBatchItem{Name: item.Name, Size: item.Size}
	}
	return result
}

func createFileBatchItemsWithParents(items []CreateBatchItem) []core.CreateFileBatchItem {
	result := make([]core.CreateFileBatchItem, len(items))
	for index, item := range items {
		result[index] = core.CreateFileBatchItem{Parent: item.Parent, Name: item.Name, Size: item.Size}
	}
	return result
}
