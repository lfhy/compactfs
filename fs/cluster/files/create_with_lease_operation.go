package files

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
)

// preparedCreateAccess is the narrow core capability needed to make the
// namespace create payload deterministic before its Authority range exists.
type preparedCreateAccess interface {
	PrepareCreateFile(context.Context, uint64, string, int64) (*core.PreparedCreateFile, error)
}

type preparedWriterLeases interface {
	PrepareAcquire(context.Context, writerlease.Request) (*writerlease.PreparedAcquire, error)
}

// createWriteLease is a durable acquisition made by create_data_with_lease but
// not yet adopted by the first direct write. It is local ownership only; the
// Authority record remains the admission proof and expiry authority.
type createWriteLease struct {
	record      writerlease.Record
	plan        directPlan
	session     string
	handle      string
	cleanupSlot bool
}

func (s *Server) createWithLeaseEnabled() bool {
	if s == nil || (s.cfg.CreateLeaseBatch == nil && s.cfg.CreateLeaseBatchHinted == nil) || s.cfg.Store == nil || s.cfg.Leases == nil ||
		(s.cfg.Encoder != "raw" && !s.asyncCompactionEnabled()) || s.cfg.FileSystem == nil || s.cfg.FileSystem.Format().Chunking != "fixed" {
		return false
	}
	if _, ok := s.cfg.FileSystem.(preparedCreateAccess); !ok {
		return false
	}
	if history, ok := s.cfg.FileSystem.(interface{ HistoryEnabled() bool }); !ok || history.HistoryEnabled() {
		return false
	}
	_, ok := s.cfg.Leases.(preparedWriterLeases)
	return ok && s.publishCommitEnabled() && s.beginPrepareEnabled()
}

// commitCreateLeaseBatch prefers the hinted committer so group commit can
// isolate a shared namespace/writerlease caller before prepare. The legacy
// callback stays for test fixtures and older product assembly.
func (s *Server) commitCreateLeaseBatch(ctx context.Context, prepare func(context.Context, uint64) ([]clustermeta.DomainPayload, error)) ([]clustermeta.Result, error) {
	if s.cfg.CreateLeaseBatchHinted != nil {
		return s.cfg.CreateLeaseBatchHinted(ctx, []string{"namespace", writerlease.Domain}, prepare)
	}
	return s.cfg.CreateLeaseBatch(ctx, prepare)
}

// handleCreateDataWithLease is an optional replacement for create_data. It
// commits the original namespace create and one writerlease acquisition in a
// single ordered weighted range. The durable lease is attached to the newly
// created shared file and first direct.begin/direct.begin_prepare adopts it
// without another Acquire. A definite pre-range failure publishes no name,
// inode, quota or lease. An indeterminate proposal is never replayed or
// followed by the legacy create path.
func (s *Server) handleCreateDataWithLease(ctx context.Context, p cluster.Principal, q request) (result any, resultErr error) {
	var prepared *core.PreparedCreateFile
	proposalPossible := false
	defer func() {
		if recovered := recover(); recovered != nil {
			// The optional committer and the core publication run inside this
			// handler. A panic after preparation cannot prove the ordered range
			// absent, so make the process-local outcome explicit before the RPC
			// connection is torn down.
			if proposalPossible {
				s.enterCreateLeaseRecovery()
				prepared.FailClosed()
			}
			result = nil
			resultErr = errors.Join(clustermeta.ErrIndeterminate, fmt.Errorf("create-with-lease panic: %v", recovered))
		}
	}()
	if !s.createWithLeaseEnabled() {
		return failure(syscall.ENOSYS), nil
	}
	cs := int64(s.cfg.FileSystem.ChunkSize())
	if q.Size < 1 || q.Size > cs || q.Size > int64(s.cfg.MaxIO) || q.Offset != 0 {
		// This request has not prepared a name or lease, so the client may use
		// the original create_data plus direct.begin path.
		return reply{CreateLeaseStatus: createLeaseFallback}, nil
	}
	if history, known := s.cfg.FileSystem.(interface{ HistoryEnabled() bool }); !known || history.HistoryEnabled() {
		return reply{CreateLeaseStatus: createLeaseFallback}, nil
	}
	// failClosed tracks the interval in which the ordered Authority range
	// could have accepted work. A panic or any response-handling failure after
	// that point must poison both the namespace and this service rather than
	// falling through the ordinary Abort path.
	failClosed := false

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return failure(syscall.ESHUTDOWN), nil
	}
	if s.blockedByQuiesce("create_data_with_lease", q.ReadOnly) {
		s.mu.Unlock()
		return failure(syscall.EBUSY), nil
	}
	current, exists := s.sessions[q.Session]
	if exists && current.principal != p.ID {
		s.mu.Unlock()
		return failure(syscall.EACCES), nil
	}
	if exists && current.closing {
		s.mu.Unlock()
		return failure(syscall.EBADF), nil
	}
	if !exists && len(s.sessions) >= s.cfg.MaxHandles {
		s.mu.Unlock()
		return failure(syscall.EMFILE), nil
	}
	current = s.touchSession(q.Session, p.ID)
	epoch := current.epoch
	if len(s.handles)+len(s.references)+s.pendingHandles >= s.cfg.MaxHandles {
		s.mu.Unlock()
		return failure(syscall.EMFILE), nil
	}
	id, err := cluster.NewSecret()
	if err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	if err := s.beginMutationLocked(); err != nil {
		s.mu.Unlock()
		return failure(err), nil
	}
	counted := true
	s.pendingHandles++
	pending := true
	defer func() {
		if counted {
			s.endMutation()
		}
	}()
	defer func() {
		if pending {
			s.mu.Lock()
			s.pendingHandles--
			s.mu.Unlock()
		}
	}()
	s.mu.Unlock()

	prepare, ok := s.cfg.FileSystem.(preparedCreateAccess)
	if !ok {
		return reply{CreateLeaseStatus: createLeaseFallback}, nil
	}
	if admit := s.cfg.EntryGateFold.CreateLeaseAdmission; admit != nil {
		// This method omits its dispatcher Gate only with this explicit
		// capability. Reject a stale runtime before reserving an inode, quota or
		// writer lease; repeat the check inside the write range so the proposal
		// remains fail-closed across this local admission.
		if err := admit(ctx); err != nil {
			return failure(err), nil
		}
	}
	created, err := prepare.PrepareCreateFile(ctx, q.Parent, q.Name, q.Size)
	if err != nil {
		return failure(err), nil
	}
	prepared = created
	released := false
	releaseCreated := func(indeterminate bool) {
		if released || created == nil {
			return
		}
		released = true
		if indeterminate {
			created.AbandonIndeterminate()
		} else {
			created.Abort()
		}
	}
	defer func() {
		// Release the namespace reservation before installing the service-wide
		// barrier. A publish batch holds Server.mu and then takes the namespace
		// mutation gate, so taking Server.mu from this path while still holding
		// the create plan's shared gate closes an ABBA cycle. The released plan
		// is already in the namespace's sticky recovery, so later namespace
		// mutations fail closed either way.
		if !released {
			releaseCreated(failClosed)
		} else if failClosed {
			// A successful Publish followed by handle-install failure has a
			// durable name but no returned owner. Preserve one authoritative
			// namespace fail-stop instead of leaving the core image usable by
			// direct callers after the client observes an error.
			created.FailClosed()
		}
		if failClosed {
			s.enterCreateLeaseRecovery()
		}
	}()
	leases, ok := s.cfg.Leases.(preparedWriterLeases)
	if !ok {
		return failure(syscall.ENOSYS), nil
	}
	cleanupSlot := false
	var acquired *writerlease.PreparedAcquire
	leaseCleanupOwned := true
	defer func() {
		if !leaseCleanupOwned {
			return
		}
		// A panic can leave a planned acquisition before the committer has
		// returned its outcome. Transfer only the exact token to the existing
		// asynchronous worker while the namespace reservation is still held;
		// never wait for Authority work from this defer. A definite pre-proposal
		// failure owns only the unused permit, even if preparation ran.
		if failClosed && acquired != nil && acquired.Record().ID != "" {
			s.releaseDurableLeaseMode(acquired.Record(), cleanupSlot, true)
		} else if cleanupSlot {
			<-s.cleanupSlots
		}
	}()
	if s.cleanupSlots != nil {
		select {
		case s.cleanupSlots <- struct{}{}:
			cleanupSlot = true
		default:
			s.flushLeaseCleanup()
			// No durable create or acquire has been prepared yet. The optional
			// optimization must not make a bounded cleanup backlog a user-visible
			// write failure; reserve nothing and let the client use its original
			// scalar create plus first-write Acquire path.
			return reply{CreateLeaseStatus: createLeaseFallback}, nil
		}
	}
	var first uint64
	// From this point onward, a panic or an unclassified return cannot prove
	// that the proposal did not reach Raft.
	failClosed = true
	proposalPossible = true
	results, err := s.commitCreateLeaseBatch(ctx, func(call context.Context, sequence uint64) ([]clustermeta.DomainPayload, error) {
		if first != 0 || acquired != nil {
			return nil, errors.New("create-with-lease prepare called more than once")
		}
		if admit := s.cfg.EntryGateFold.CreateLeaseAdmission; admit != nil {
			if err := admit(call); err != nil {
				return nil, err
			}
		}
		first = sequence
		if err := created.Bind(sequence); err != nil {
			return nil, err
		}
		acquired, err = leases.PrepareAcquire(call, writerlease.Request{
			NamespaceID: s.cfg.NamespaceID, FileID: created.Inode(), WriterID: p.ID,
			SessionID: q.Session, HandleID: id, Start: 0, End: q.Size, Exclusive: true,
			TTL: s.writerLeaseTTL(),
		})
		if err != nil {
			return nil, err
		}
		if err := acquired.Bind(sequence + 1); err != nil {
			return nil, err
		}
		return []clustermeta.DomainPayload{
			{Domain: "namespace", Payload: created.Payload()},
			{Domain: writerlease.Domain, Payload: acquired.Payload()},
		}, nil
	})
	if err != nil {
		if errors.Is(err, clustermeta.ErrIndeterminate) || len(results) != 0 {
			// A committer which returned any planned result has crossed the
			// proposal boundary, even if it labels the error differently.
			releaseCreated(true)
			s.enterCreateLeaseRecovery()
			return nil, errors.Join(clustermeta.ErrIndeterminate, err)
		}
		// Authority guarantees this is a pre-index definite failure.
		failClosed = false
		return failure(err), nil
	}
	if acquired == nil || first == 0 || len(results) != 2 || results[0].Sequence != first || results[1].Sequence != first+1 {
		releaseCreated(true)
		s.enterCreateLeaseRecovery()
		return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("create-with-lease returned an incomplete ordered prefix"))
	}
	record := acquired.Record()
	if record.ID == "" || record.FileID != created.Inode() || record.NamespaceID != s.cfg.NamespaceID ||
		record.WriterID != p.ID || record.SessionID != q.Session || record.HandleID != id ||
		record.Start != 0 || record.End != q.Size || !time.Now().Before(record.Expires) {
		releaseCreated(true)
		s.enterCreateLeaseRecovery()
		return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("create-with-lease record differs from prepared command"))
	}
	coreFile, err := created.Publish(first)
	released = true
	if err != nil {
		s.enterCreateLeaseRecovery()
		return nil, errors.Join(clustermeta.ErrIndeterminate, fmt.Errorf("publish created namespace image: %w", err))
	}
	owned := true
	defer func() {
		if owned {
			cleanupOpenedData(ctx, coreFile)
		}
	}()
	entry := created.Entry()
	plan := directPlan{
		GrantFormat: directGrantFormat, ID: record.ID, LeaseEpoch: record.Epoch,
		LeaseFence: record.Fence, Version: core.ExternalVersion(entry), Size: entry.Size,
		Index: 0, Expires: record.Expires, RenewAfter: renewAfter(time.Now(), record.Expires),
	}

	tried := make(map[uint64]struct{})
	for {
		if err := lockContext(ctx, &s.mu); err != nil {
			return nil, err
		}
		if refusal := s.dataHandleAdmissionRefusalLocked(p, q, epoch); refusal != 0 {
			s.mu.Unlock()
			return failure(refusal), nil
		}
		f := s.files[record.FileID]
		if f != nil && f.retiring {
			s.mu.Unlock()
			if err := waitOpenRetry(ctx); err != nil {
				return nil, err
			}
			continue
		}
		if f == nil && len(s.files)+s.pendingFiles >= s.cfg.MaxHandles {
			s.mu.Unlock()
			if err := s.evictIdleOpenFile(ctx, tried); err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if err == syscall.EMFILE {
					return failure(err), nil
				}
			}
			continue
		}
		s.pendingHandles--
		pending = false
		if f == nil {
			f = &sharedFile{file: coreFile}
			s.files[record.FileID] = f
			owned = false
		} else if f.createLease != nil {
			s.mu.Unlock()
			return failure(syscall.EAGAIN), nil
		}
		f.createLease = &createWriteLease{record: record, plan: plan, session: q.Session, handle: id, cleanupSlot: cleanupSlot}
		s.handles[id] = remoteHandle{file: f, principal: p.ID, session: q.Session}
		f.refs++
		leaseCleanupOwned = false
		s.mu.Unlock()
		if owned {
			owned = false
			cleanupOpenedData(ctx, coreFile)
		}
		failClosed = false
		return reply{Handle: id, Entry: stripEntry(entry), Direct: &plan}, nil
	}
}

// enterCreateLeaseRecovery installs a sticky mutation barrier after a create
// range has an unknown outcome or the durable create cannot return its handle.
// There is no online namespace replay/readback protocol yet, so continuing
// mutations could reuse a name whose native command applies later. Reads remain
// available and an operator restart reconstructs RAM from the native image.
func (s *Server) enterCreateLeaseRecovery() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.enterCreateLeaseRecoveryLocked()
	s.mu.Unlock()
}

func (s *Server) enterCreateLeaseRecoveryLocked() {
	if s == nil {
		return
	}
	s.recoveryRequired = true
}

func (s *Server) releaseCreateLeaseLocked(f *sharedFile) {
	if f == nil || f.createLease == nil {
		return
	}
	reserved := f.createLease
	f.createLease = nil
	s.releaseDurableLeaseMode(reserved.record, reserved.cleanupSlot, true)
}

// createLeaseMatch classifies the file's reserved first-write lease against
// this request under Server.mu. exact means the reservation can be adopted as
// the direct plan without another Acquire; owned means it belongs to this
// session/handle but cannot serve this window, so it must be released before
// the ordinary Acquire observes the old durable range.
func createLeaseMatch(f *sharedFile, q request, cs int64) (exact, owned bool) {
	if f == nil || f.createLease == nil {
		return false, false
	}
	reserved := f.createLease
	owned = reserved.session == q.Session && reserved.handle == q.Handle
	exact = owned && q.Offset == 0 && q.Size == reserved.plan.Size && q.Size > 0 && q.Size <= cs &&
		time.Now().Before(reserved.record.Expires)
	return exact, owned
}

func (s *Server) takeCreateLeaseLocked(f *sharedFile, q request, cs int64) (*createWriteLease, *createWriteLease) {
	exact, owned := createLeaseMatch(f, q, cs)
	if !exact && !owned {
		return nil, nil
	}
	reserved := f.createLease
	f.createLease = nil
	if exact {
		return reserved, nil
	}
	// The creator's first attempt cannot use the reserved window. Remove it
	// under the state lock, then release it synchronously before the normal
	// Acquire can observe the old durable range.
	return nil, reserved
}

// releaseCreateLeaseMismatch makes the mismatch fallback deterministic. The
// ordinary Acquire must not race the asynchronously queued close cleanup and
// incorrectly report the creator's own stale reservation as a conflict.
func (s *Server) releaseCreateLeaseMismatch(reserved *createWriteLease) error {
	if reserved == nil {
		return nil
	}
	if reserved.cleanupSlot && s.cleanupSlots != nil {
		defer func() { <-s.cleanupSlots }()
	}
	if s.cfg.Leases == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := s.cfg.Leases.Release(ctx, reserved.record.ID, reserved.record.Epoch)
	if errors.Is(err, writerlease.ErrStale) {
		// An expired token no longer reserves the new range.
		return nil
	}
	return err
}
