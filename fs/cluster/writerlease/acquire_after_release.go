package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// AcquireAfterRelease acquires a lease and releases up to MaxReleaseBatch exact
// cleanup tokens in one durable Authority decision. As in ReleaseBatch, absent,
// renewed or altered cleanup tokens are ignored. Cleanup is not committed if
// acquisition planning fails. This uses the existing v1 acquire Remove field;
// it does not independently submit a release or retry a failed acquisition.
//
// The caller retains records and must not mutate them during the initial copy.
// Success returns the installed token after commit and Apply. Only
// authority.ErrIndeterminate returns a nonzero token alongside an error: it
// identifies a possibly committed acquisition for exact cleanup, not success.
// In that case the cleanup tokens may also already have been released.
func (m *Manager) AcquireAfterRelease(ctx context.Context, req Request, records []Record) (Record, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	if len(records) > MaxReleaseBatch {
		return Record{}, fmt.Errorf("%w: acquire cleanup exceeds %d tokens", ErrInvalid, MaxReleaseBatch)
	}
	selected := append([]Record(nil), records...)
	req, err := normalize(req)
	if err != nil {
		return Record{}, err
	}
	if req.ID == "" {
		req.ID, err = cluster.NewSecret()
		if err != nil {
			return Record{}, err
		}
	}
	var record Record
	_, err = m.authority.Transact(ctx, Domain, func(call context.Context, _ uint64) ([]byte, error) {
		if err := call.Err(); err != nil {
			return nil, err
		}
		m.mu.RLock()
		leases, fence, epoch := cloneState(m.state)
		m.mu.RUnlock()
		remove := make([]string, 0, len(selected))
		for _, expected := range selected {
			current, ok := leases[expected.ID]
			// Keep ReleaseBatch's complete exact-token match. Deleting only
			// after a match also lets stale-first duplicates select a later
			// current token, while each matching ID is selected just once.
			if !ok || current.Epoch != expected.Epoch || current.Fence != fence || current.Fence != expected.Fence || !sameOwner(current, expected) || !current.Expires.Equal(expected.Expires) {
				continue
			}
			delete(leases, current.ID)
			remove = append(remove, current.ID)
		}
		e, err := planAcquisition(state{leases: leases, fence: fence, epoch: epoch}, req, m.now(), m.max)
		if err != nil {
			return nil, err
		}
		if err := call.Err(); err != nil {
			return nil, err
		}
		e.Remove = append(e.Remove, remove...)
		sort.Strings(e.Remove)
		payload, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		record = e.Record
		return payload, nil
	})
	if err != nil && !errors.Is(err, authority.ErrIndeterminate) {
		return Record{}, err
	}
	return record, err
}
