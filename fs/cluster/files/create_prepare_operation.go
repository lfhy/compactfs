package files

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
)

func (s *Server) createPrepareEnabled() bool {
	return s.createWithLeaseEnabled() && s.beginPrepareEnabled()
}

// handleCreateDataPrepare composes the existing create-with-lease and
// begin/prepare handlers behind one authenticated control request. It removes
// one client-to-Meta round trip only: the create and prepare Authority ranges,
// RF3 receipts, native Apply/Sync and all Lease/Fencing/CAS checks are retained.
//
// A fallback before create returns no handle and proves no mutation occurred.
// Once a handle exists, every prepare outcome returns it so the client closes the
// same file and never issues a second create.
func (s *Server) handleCreateDataPrepare(ctx context.Context, p cluster.Principal, q request) (result any, resultErr error) {
	var created reply
	createdReady := false
	defer func() {
		if recovered := recover(); recovered != nil {
			if createdReady {
				s.enterCreateLeaseRecovery()
			}
			r := failure(fmt.Errorf("fused create/prepare panic: %v", recovered))
			if createdReady {
				r.Handle, r.Entry, r.CreateDirect = created.Handle, created.Entry, created.Direct
			}
			result, resultErr = r, nil
		}
	}()
	if !s.createPrepareEnabled() {
		return reply{CreateLeaseStatus: createLeaseFallback}, nil
	}
	createdResult, err := s.handleCreateDataWithLease(ctx, p, q)
	if err != nil {
		return nil, err
	}
	created, ok := createdResult.(reply)
	if !ok {
		// The create handler can only return a reply or an error. Any other
		// shape cannot prove that its namespace range remained absent.
		s.enterCreateLeaseRecovery()
		return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("fused create returned an unknown result"))
	}
	if created.Errno != 0 {
		return created, nil
	}
	if created.CreateLeaseStatus == createLeaseFallback {
		if created.Handle != "" || created.Direct != nil || created.Entry.Inode != 0 {
			s.enterCreateLeaseRecovery()
			return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("fused create fallback retained ownership"))
		}
		return reply{CreateLeaseStatus: createLeaseFallback}, nil
	}
	if created.CreateLeaseStatus != "" || created.Handle == "" || created.Entry.Inode == 0 || created.Direct == nil || created.Direct.ID == "" {
		s.enterCreateLeaseRecovery()
		return nil, errors.Join(clustermeta.ErrIndeterminate, errors.New("fused create returned an incomplete handle"))
	}
	createdReady = true
	preparedQuery := q
	preparedQuery.Handle = created.Handle
	preparedResult, prepareErr := s.handleDirectBeginPrepare(ctx, p, preparedQuery)
	if prepareErr != nil {
		// The create is durable and its handle may exist. Return that exact
		// ownership with the definite request error so the client can close it;
		// a transport failure remains unknown and is never replayed.
		r := failure(prepareErr)
		r.Handle, r.Entry, r.CreateDirect, r.Direct = created.Handle, created.Entry, created.Direct, created.Direct
		return r, nil
	}
	prepared, ok := preparedResult.(reply)
	if !ok {
		r := failure(syscall.EIO)
		r.Handle, r.Entry, r.CreateDirect, r.Direct = created.Handle, created.Entry, created.Direct, created.Direct
		return r, nil
	}
	prepared.Handle, prepared.Entry, prepared.CreateDirect = created.Handle, created.Entry, created.Direct
	if prepared.Errno != 0 || prepared.BeginPrepareStatus != beginPreparePrepared {
		if prepared.Object != nil {
			// A non-prepared response must not have allocated an upload whose
			// ownership the client could retry. Fail closed while retaining the
			// durable create handle for ordinary Close.
			s.enterCreateLeaseRecovery()
			r := failure(syscall.EIO)
			r.Handle, r.Entry, r.CreateDirect = created.Handle, created.Entry, created.Direct
			return r, nil
		}
		if prepared.Direct == nil {
			prepared.Direct = created.Direct
		}
		return prepared, nil
	}
	if prepared.Direct == nil || prepared.Object == nil || !validWholeFileCreatePlan(*created.Direct, *prepared.Direct, q.Size) {
		s.enterCreateLeaseRecovery()
		r := failure(syscall.EIO)
		r.Handle, r.Entry, r.CreateDirect = created.Handle, created.Entry, created.Direct
		return r, nil
	}
	return prepared, nil
}
