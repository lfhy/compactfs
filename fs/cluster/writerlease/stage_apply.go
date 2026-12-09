package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// leaseDelta records only the affected IDs and at most one replacement. Its
// size is bounded by the decoded event and the manager's lease capacity; it
// never copies the complete live lease map just to acquire or renew one token.
type leaseDelta struct {
	remove map[string]struct{}
	put    bool
	record Record
	reset  map[string]Record
}

// stageApply lends mu to exactly one finish callback. Authority calls it below
// its serialized apply lock, before its journal transaction; while mu is lent,
// readers cannot observe a partial token or an unapplied watermark. Neither
// validation nor either finish calls Authority or performs native I/O. Only
// Publish changes state, after journal durability; Discard merely releases mu.
//
// Apply also uses this path for already-decided replay, so it deliberately does
// not observe ctx. Authority owns cancellation before the atomic transaction
// and must publish a transaction which committed despite caller cancellation.
func (m *Manager) stageApply(_ context.Context, sequence uint64, payload []byte) (authority.StagedApply, error) {
	return m.stageEvent(sequence, payload, false)
}

func decodeLeaseEvent(payload []byte) (event, error) {
	var e event
	if err := json.Unmarshal(payload, &e); err != nil {
		return event{}, err
	}
	switch e.Version {
	case eventVersion:
		if e.Operation == "revoke" || e.Epoch == 0 {
			return event{}, errors.New("unsupported writerlease event")
		}
	case revokeEventVersion:
		if e.Operation != "revoke" || e.Epoch == 0 {
			return event{}, errors.New("unsupported writerlease event")
		}
	case relocatableReleaseVersion:
		// Epoch is deliberately zero: this event must remain valid at whatever
		// Authority sequence the enclosing range receives.
		if e.Operation != "release" || e.Epoch != 0 || e.Record.ID == "" || e.Record.Epoch == 0 || e.Record.Fence == 0 || e.Fence == 0 || len(e.Targets) != 0 {
			return event{}, errors.New("unsupported writerlease event")
		}
	case relocatableReleaseBatchVersion:
		if e.Operation != "release" || e.Epoch != 0 || e.Fence == 0 || e.Record != (Record{}) || len(e.Targets) < 2 || len(e.Targets) > MaxReleaseBatch {
			return event{}, errors.New("unsupported writerlease event")
		}
		seen := make(map[string]struct{}, len(e.Targets))
		for _, target := range e.Targets {
			if target.ID == "" || target.Epoch == 0 || target.Fence != e.Fence {
				return event{}, errors.New("unsupported writerlease event")
			}
			if _, duplicate := seen[target.ID]; duplicate {
				return event{}, errors.New("unsupported writerlease event")
			}
			seen[target.ID] = struct{}{}
		}
	default:
		return event{}, errors.New("unsupported writerlease event")
	}
	return e, nil
}

func (m *Manager) stageEvent(sequence uint64, payload []byte, replay bool) (authority.StagedApply, error) {
	e, err := decodeLeaseEvent(payload)
	if err != nil {
		return authority.StagedApply{}, err
	}
	m.mu.Lock()
	// Only Authority-verified ordinary replay can revisit an applied sequence.
	if replay && sequence > 0 && sequence <= m.state.applied {
		return authority.StagedApply{Publish: m.mu.Unlock, Discard: m.mu.Unlock}, nil
	}
	delta, err := m.stageLeaseDelta(m.state, e)
	if err != nil {
		m.mu.Unlock()
		return authority.StagedApply{}, err
	}
	return authority.StagedApply{
		Publish: func() {
			publishLeaseDelta(&m.state, delta, e, sequence)
			m.mu.Unlock()
		},
		Discard: m.mu.Unlock,
	}, nil
}

// stageLeaseDelta validates without locking or changing s. Both scalar staging
// and batch virtual-state validation use the same ownership/fence boundaries.
func (m *Manager) stageLeaseDelta(s state, e event) (leaseDelta, error) {
	if e.Version == relocatableReleaseVersion || e.Version == relocatableReleaseBatchVersion {
		if e.Fence > s.fence {
			return leaseDelta{}, ErrStale
		}
		targets := e.Targets
		if e.Version == relocatableReleaseVersion {
			targets = []Record{e.Record}
		}
		remove := make(map[string]struct{}, len(targets))
		for _, target := range targets {
			if target.Fence != e.Fence {
				return leaseDelta{}, ErrStale
			}
			old, ok := s.leases[target.ID]
			if !ok {
				// A missing record means the desired end state already holds: the
				// lease was released earlier or a fence advance cleared it. This is
				// what makes an exact release safe to carry inside a later ordered
				// publish range whose apply may observe a newer fence. A record that
				// still exists under a different owner/epoch/fence is never touched.
				continue
			}
			if e.Fence != s.fence || !sameOwner(old, target) || old.Epoch != target.Epoch || old.Fence != target.Fence {
				return leaseDelta{}, ErrStale
			}
			remove[target.ID] = struct{}{}
		}
		if len(remove) == 0 {
			return leaseDelta{}, nil
		}
		return leaseDelta{remove: remove}, nil
	}
	if e.Epoch != s.epoch+1 || (e.Operation != "fence" && e.Fence != s.fence) {
		return leaseDelta{}, errors.New("writerlease event sequence or fence mismatch")
	}
	var delta leaseDelta
	switch e.Operation {
	case "acquire":
		if e.Record.ID == "" || e.Record.Fence != e.Fence || e.Record.Epoch != e.Epoch || e.Record.Expires.IsZero() {
			return leaseDelta{}, errors.New("invalid writerlease acquisition")
		}
		if len(e.Remove) != 0 {
			delta.remove = make(map[string]struct{}, min(len(e.Remove), len(s.leases)))
			for _, id := range e.Remove {
				if _, exists := s.leases[id]; exists {
					delta.remove[id] = struct{}{}
				}
			}
		}
		for id, held := range s.leases {
			if _, removed := delta.remove[id]; removed || id == e.Record.ID {
				continue
			}
			if rangesConflict(e.Record, held) {
				return leaseDelta{}, errors.New("writerlease acquisition overlaps applied lease")
			}
		}
		old, exists := s.leases[e.Record.ID]
		if _, removed := delta.remove[e.Record.ID]; removed {
			exists = false
		}
		if exists {
			if !sameOwner(old, e.Record) {
				return leaseDelta{}, ErrConflict
			}
		} else if len(s.leases)-len(delta.remove) >= m.max {
			return leaseDelta{}, ErrCapacity
		}
		delta.put, delta.record = true, e.Record
	case "renew":
		old, ok := s.leases[e.Record.ID]
		if !ok || !sameOwner(old, e.Record) || e.Record.Epoch != e.Epoch || e.Record.Fence != e.Fence || !e.Record.Expires.After(old.Expires) {
			return leaseDelta{}, ErrStale
		}
		delta.put, delta.record = true, e.Record
	case "release":
		old, ok := s.leases[e.Record.ID]
		if !ok || !sameOwner(old, e.Record) || old.Epoch != e.Record.Epoch || old.Fence != e.Fence {
			return leaseDelta{}, ErrStale
		}
		delta.remove = map[string]struct{}{e.Record.ID: {}}
	case "revoke":
		if len(e.Targets) == 0 || strings.TrimSpace(e.Reason) == "" || len(e.Reason) > MaxReasonBytes {
			return leaseDelta{}, errors.New("invalid writerlease revoke")
		}
		delta.remove = make(map[string]struct{}, min(len(e.Targets), len(s.leases)))
		for _, target := range e.Targets {
			if target.ID == "" || target.Epoch == 0 || target.Fence != e.Fence {
				return leaseDelta{}, errors.New("invalid writerlease revoke target")
			}
			if _, duplicate := delta.remove[target.ID]; duplicate {
				return leaseDelta{}, errors.New("duplicate writerlease revoke target")
			}
			old, ok := s.leases[target.ID]
			if !ok || !sameOwner(old, target) || old.Epoch != target.Epoch || old.Fence != target.Fence {
				return leaseDelta{}, ErrStale
			}
			delta.remove[target.ID] = struct{}{}
		}
	case "fence":
		if e.Fence != s.fence+1 {
			return leaseDelta{}, errors.New("writerlease fence did not advance exactly once")
		}
		// Allocate before the durable transaction; Publish only assigns it.
		delta.reset = make(map[string]Record)
	default:
		return leaseDelta{}, errors.New("unknown writerlease operation")
	}
	return delta, nil
}

func publishLeaseDelta(s *state, delta leaseDelta, e event, sequence uint64) {
	if delta.reset != nil {
		s.leases = delta.reset
	} else {
		for id := range delta.remove {
			delete(s.leases, id)
		}
		if delta.put {
			s.leases[delta.record.ID] = delta.record
		}
	}
	if e.Version == relocatableReleaseVersion || e.Version == relocatableReleaseBatchVersion {
		// The relocatable release is ordered by the Authority sequence but owns
		// no domain epoch; consuming one here would make the epoch depend on
		// where an enclosing range happened to place this command.
		s.applied = sequence
		return
	}
	s.fence, s.epoch, s.applied = e.Fence, e.Epoch, sequence
}
