package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// MaxAcquireBatch bounds an explicit caller-owned group of existing v1 events.
const MaxAcquireBatch = 64

// AcquireRequest binds one acquisition to its caller's cancellation. A nil
// Context uses AcquireBatch's context. Requests remain caller-owned and must
// not be mutated during the call's initial copy.
type AcquireRequest struct {
	Context context.Context
	Request Request
}

// AcquireBatch plans all acquisitions once under the Authority gate against a
// private lease state. Any validation error rejects the entire group before
// proposal. Every selected Context remains linked until the call completes;
// one cancellation cancels the whole group, without extending short deadlines.
//
// Success returns records in input order after durable commit and Apply. Only
// ErrIndeterminate returns nonnil records alongside an error: these identify
// possibly committed tokens for exact cleanup, never successful installation
// or automatic replay. Other engines fail closed without scalar fallback.
func (m *Manager) AcquireBatch(ctx context.Context, requests []AcquireRequest) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(requests) > MaxAcquireBatch {
		return nil, fmt.Errorf("%w: acquire batch exceeds %d requests", ErrInvalid, MaxAcquireBatch)
	}
	if len(requests) == 0 {
		return nil, nil
	}
	selected := append([]AcquireRequest(nil), requests...)
	group, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stops := make([]func() bool, 0, len(selected))
	ids := make(map[string]struct{}, len(selected))
	defer func() {
		for _, stop := range stops {
			stop()
		}
	}()
	for i := range selected {
		call := selected[i].Context
		if call == nil {
			call = ctx
			selected[i].Context = call
		}
		if err := call.Err(); err != nil {
			return nil, err
		}
		stops = append(stops, context.AfterFunc(call, func() { cancel(call.Err()) }))
		req, err := normalize(selected[i].Request)
		if err != nil {
			return nil, fmt.Errorf("%w: acquisition %d: %v", ErrInvalid, i, err)
		}
		if req.ID == "" {
			req.ID, err = cluster.NewSecret()
			if err != nil {
				return nil, err
			}
		}
		if _, exists := ids[req.ID]; exists {
			return nil, fmt.Errorf("%w: duplicate acquire batch ID", ErrInvalid)
		}
		ids[req.ID] = struct{}{}
		selected[i].Request = req
	}
	var records []Record
	_, err := m.authority.TransactWALOnlyBatch(group, Domain, func(call context.Context, first uint64) ([][]byte, error) {
		if first == 0 || uint64(len(selected)-1) > ^uint64(0)-first {
			return nil, fmt.Errorf("%w: acquisition sequence exhausted", ErrInvalid)
		}
		m.mu.RLock()
		leases, fence, epoch := cloneState(m.state)
		virtual := state{leases: leases, fence: fence, epoch: epoch, applied: m.state.applied}
		m.mu.RUnlock()
		// One logical clock cut prevents later planning from expiring an
		// earlier token of this same group after a wall-clock forward jump.
		now := m.now()
		payloads := make([][]byte, len(selected))
		planned := make([]Record, len(selected))
		for i, item := range selected {
			if err := call.Err(); err != nil {
				return nil, err
			}
			if err := item.Context.Err(); err != nil {
				cancel(err)
				return nil, err
			}
			e, err := planAcquisition(virtual, item.Request, now, m.max)
			if err != nil {
				return nil, err
			}
			payloads[i], err = json.Marshal(e)
			if err != nil {
				return nil, err
			}
			delta, err := m.stageLeaseDelta(virtual, e)
			if err != nil {
				return nil, err
			}
			publishLeaseDelta(&virtual, delta, e, first+uint64(i))
			planned[i] = e.Record
		}
		// AfterFunc callbacks may not have run yet. Recheck every selected
		// caller synchronously before handing owned payloads to Authority.
		for _, item := range selected {
			if err := item.Context.Err(); err != nil {
				cancel(err)
				return nil, err
			}
		}
		records = planned
		return payloads, nil
	})
	if err != nil {
		if cause := context.Cause(group); cause != nil {
			err = errors.Join(err, cause)
		}
		if errors.Is(err, authority.ErrIndeterminate) {
			return records, err
		}
		return nil, err
	}
	return records, nil
}

// planAcquisition observes only a committed/private state. The caller advances
// its private state only after encoding and validating the complete event.
func planAcquisition(s state, req Request, now time.Time, max int) (event, error) {
	record := Record{ID: req.ID, NamespaceID: req.NamespaceID, FileID: req.FileID,
		WriterID: req.WriterID, SessionID: req.SessionID, HandleID: req.HandleID,
		Start: req.Start, End: req.End, Exclusive: req.Exclusive, Expires: now.Add(req.TTL)}
	remove := make([]string, 0)
	reused := false
	for id, held := range s.leases {
		if !now.Before(held.Expires) {
			remove = append(remove, id)
			continue
		}
		if id == record.ID {
			if !sameOwner(record, held) {
				return event{}, fmt.Errorf("%w: lease ID belongs to another owner", ErrConflict)
			}
			reused = true
			continue
		}
		if rangesConflict(record, held) {
			return event{}, fmt.Errorf("%w: held by %s until %s", ErrConflict, held.ID, held.Expires.Format(time.RFC3339Nano))
		}
	}
	if !reused && len(s.leases)-len(remove) >= max {
		return event{}, ErrCapacity
	}
	if s.epoch == ^uint64(0) {
		return event{}, fmt.Errorf("%w: lease epoch exhausted", ErrInvalid)
	}
	record.Fence, record.Epoch = s.fence, s.epoch+1
	return event{Version: eventVersion, Operation: "acquire", Fence: s.fence,
		Epoch: record.Epoch, Record: record, Remove: remove}, nil
}
