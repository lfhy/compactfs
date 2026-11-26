package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

// MaxReleaseBatch bounds the work and existing v2 revoke payload produced by
// one cleanup attempt. It does not change the journal or snapshot format.
const MaxReleaseBatch = 64

// ReleaseBatch releases matching exact tokens with one durable Authority
// command. Superseded, absent or altered tokens are ignored: best-effort plan
// cleanup must never release a newer lease. Success does not assert that every
// supplied token matched. An empty or entirely stale batch writes no event.
// The caller retains the records and must not mutate them during this call.
func (m *Manager) ReleaseBatch(ctx context.Context, records []Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(records) > MaxReleaseBatch {
		return fmt.Errorf("%w: release batch exceeds %d tokens", ErrInvalid, MaxReleaseBatch)
	}
	if len(records) == 0 {
		return nil
	}
	_, err := m.authority.Transact(ctx, Domain, func(ctx context.Context, _ uint64) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		m.mu.RLock()
		fence, epoch := m.state.fence, m.state.epoch
		targets := make([]Record, 0, len(records))
		seen := make(map[string]struct{}, len(records))
		for _, expected := range records {
			current, ok := m.state.leases[expected.ID]
			if !ok || current.Epoch != expected.Epoch || current.Fence != fence || current.Fence != expected.Fence || !sameOwner(current, expected) || !current.Expires.Equal(expected.Expires) {
				continue
			}
			// Only matching tokens participate in deduplication. An earlier
			// stale token for this ID must not hide a later current token.
			if _, duplicate := seen[current.ID]; duplicate {
				continue
			}
			seen[current.ID] = struct{}{}
			targets = append(targets, current)
		}
		m.mu.RUnlock()
		if len(targets) == 0 {
			return nil, errNoMatch
		}
		if len(targets) == 1 {
			// Keep the existing compact v1 shape for an isolated release;
			// v2 carries the target list needed by actual multi-token work.
			return json.Marshal(event{Version: eventVersion, Operation: "release", Fence: fence, Epoch: epoch + 1, Record: targets[0], Reason: "release"})
		}
		sort.Slice(targets, func(i, j int) bool { return targets[i].ID < targets[j].ID })
		return json.Marshal(event{Version: revokeEventVersion, Operation: "revoke", Fence: fence, Epoch: epoch + 1, Targets: targets, Reason: "release"})
	})
	if errors.Is(err, errNoMatch) {
		return nil
	}
	return err
}
