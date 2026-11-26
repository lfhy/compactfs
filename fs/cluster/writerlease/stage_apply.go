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

func (m *Manager) stageEvent(sequence uint64, payload []byte, replay bool) (authority.StagedApply, error) {
	var e event
	if err := json.Unmarshal(payload, &e); err != nil {
		return authority.StagedApply{}, err
	}
	if (e.Version != eventVersion && e.Version != revokeEventVersion) || e.Operation == "revoke" && e.Version != revokeEventVersion || e.Version == revokeEventVersion && e.Operation != "revoke" || e.Epoch == 0 {
		return authority.StagedApply{}, errors.New("unsupported writerlease event")
	}
	m.mu.Lock()
	staged := false
	defer func() {
		if !staged {
			m.mu.Unlock()
		}
	}()
	// Ordinary replay may revisit a verified journal sequence after restart
	// reconciliation repaired the domain but not the engine's FSM marker.
	// Authority has already checked the entry hash/decision; a fresh Stage
	// never uses this skip and still validates the exact next epoch below.
	if replay && sequence > 0 && sequence <= m.state.applied {
		staged = true
		return authority.StagedApply{Publish: m.mu.Unlock, Discard: m.mu.Unlock}, nil
	}
	if e.Epoch != m.state.epoch+1 || (e.Operation != "fence" && e.Fence != m.state.fence) {
		return authority.StagedApply{}, errors.New("writerlease event sequence or fence mismatch")
	}
	var delta leaseDelta
	switch e.Operation {
	case "acquire":
		if e.Record.ID == "" || e.Record.Fence != e.Fence || e.Record.Epoch != e.Epoch || e.Record.Expires.IsZero() {
			return authority.StagedApply{}, errors.New("invalid writerlease acquisition")
		}
		if len(e.Remove) != 0 {
			delta.remove = make(map[string]struct{}, min(len(e.Remove), len(m.state.leases)))
			for _, id := range e.Remove {
				if _, exists := m.state.leases[id]; exists {
					delta.remove[id] = struct{}{}
				}
			}
		}
		for id, held := range m.state.leases {
			if _, removed := delta.remove[id]; removed || id == e.Record.ID {
				continue
			}
			if rangesConflict(e.Record, held) {
				return authority.StagedApply{}, errors.New("writerlease acquisition overlaps applied lease")
			}
		}
		old, exists := m.state.leases[e.Record.ID]
		if _, removed := delta.remove[e.Record.ID]; removed {
			exists = false
		}
		if exists {
			if !sameOwner(old, e.Record) {
				return authority.StagedApply{}, ErrConflict
			}
		} else if len(m.state.leases)-len(delta.remove) >= m.max {
			return authority.StagedApply{}, ErrCapacity
		}
		delta.put, delta.record = true, e.Record
	case "renew":
		old, ok := m.state.leases[e.Record.ID]
		if !ok || !sameOwner(old, e.Record) || e.Record.Epoch != e.Epoch || e.Record.Fence != e.Fence || !e.Record.Expires.After(old.Expires) {
			return authority.StagedApply{}, ErrStale
		}
		delta.put, delta.record = true, e.Record
	case "release":
		old, ok := m.state.leases[e.Record.ID]
		if !ok || !sameOwner(old, e.Record) || old.Epoch != e.Record.Epoch || old.Fence != e.Fence {
			return authority.StagedApply{}, ErrStale
		}
		delta.remove = map[string]struct{}{e.Record.ID: {}}
	case "revoke":
		if len(e.Targets) == 0 || strings.TrimSpace(e.Reason) == "" || len(e.Reason) > MaxReasonBytes {
			return authority.StagedApply{}, errors.New("invalid writerlease revoke")
		}
		delta.remove = make(map[string]struct{}, min(len(e.Targets), len(m.state.leases)))
		for _, target := range e.Targets {
			if target.ID == "" || target.Epoch == 0 || target.Fence != e.Fence {
				return authority.StagedApply{}, errors.New("invalid writerlease revoke target")
			}
			if _, duplicate := delta.remove[target.ID]; duplicate {
				return authority.StagedApply{}, errors.New("duplicate writerlease revoke target")
			}
			old, ok := m.state.leases[target.ID]
			if !ok || !sameOwner(old, target) || old.Epoch != target.Epoch || old.Fence != target.Fence {
				return authority.StagedApply{}, ErrStale
			}
			delta.remove[target.ID] = struct{}{}
		}
	case "fence":
		if e.Fence != m.state.fence+1 {
			return authority.StagedApply{}, errors.New("writerlease fence did not advance exactly once")
		}
		// Allocate before the durable transaction; Publish only assigns it.
		delta.reset = make(map[string]Record)
	default:
		return authority.StagedApply{}, errors.New("unknown writerlease operation")
	}
	staged = true
	return authority.StagedApply{
		Publish: func() {
			if delta.reset != nil {
				m.state.leases = delta.reset
			} else {
				for id := range delta.remove {
					delete(m.state.leases, id)
				}
				if delta.put {
					m.state.leases[delta.record.ID] = delta.record
				}
			}
			m.state.fence = e.Fence
			m.state.epoch = e.Epoch
			m.state.applied = sequence
			m.mu.Unlock()
		},
		Discard: m.mu.Unlock,
	}, nil
}
