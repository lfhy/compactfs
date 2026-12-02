package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/fs/cluster"
)

// PrepareAcquireBatch plans several independent acquisitions against one
// coherent committed-state view. Each later request observes the private
// effect of every earlier request, including epoch advancement and aggregate
// capacity. The returned plans are unbound and do not change visible manager
// state; ordered-range callers bind and submit them with the real Authority
// sequences.
func (m *Manager) PrepareAcquireBatch(ctx context.Context, requests []Request) ([]*PreparedAcquire, error) {
	if m == nil || m.authority == nil {
		return nil, errors.New("writerlease manager is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(requests) == 0 || len(requests) > MaxAcquireBatch {
		return nil, fmt.Errorf("%w: prepared acquire batch must contain 1..%d requests", ErrInvalid, MaxAcquireBatch)
	}

	selected := make([]Request, len(requests))
	ids := make(map[string]struct{}, len(requests))
	for index, request := range requests {
		normalized, err := normalize(request)
		if err != nil {
			return nil, fmt.Errorf("%w: acquisition %d: %v", ErrInvalid, index, err)
		}
		if normalized.ID == "" {
			normalized.ID, err = cluster.NewSecret()
			if err != nil {
				return nil, err
			}
		}
		if _, duplicate := ids[normalized.ID]; duplicate {
			return nil, fmt.Errorf("%w: duplicate prepared acquire ID", ErrInvalid)
		}
		ids[normalized.ID] = struct{}{}
		selected[index] = normalized
	}

	m.mu.RLock()
	leases, fence, epoch := cloneState(m.state)
	applied := m.state.applied
	m.mu.RUnlock()
	virtual := state{leases: leases, fence: fence, epoch: epoch, applied: applied}
	// One logical clock cut prevents a later member from expiring an earlier
	// member if the wall clock advances while this bounded group is planned.
	now := m.now()
	prepared := make([]*PreparedAcquire, len(selected))
	for index, request := range selected {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e, err := planAcquisition(virtual, request, now, m.max)
		if err != nil {
			return nil, err
		}
		payload, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		delta, err := m.stageLeaseDelta(virtual, e)
		if err != nil {
			return nil, err
		}
		publishLeaseDelta(&virtual, delta, e, virtual.applied+1)
		prepared[index] = &PreparedAcquire{record: e.Record, payload: append([]byte(nil), payload...)}
	}
	return prepared, nil
}
