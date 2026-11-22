// Package writerlease implements durable, range-scoped writer leases in the
// shared authority log. Lease validation is a metadata commit precondition, so
// revocation and mapping publication share one linearization gate.
package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

const (
	Domain       = "writer-lease"
	eventVersion = 1
	DefaultMax   = 4096
	MinTTL       = time.Second
	MaxTTL       = 5 * time.Minute
)

var (
	ErrConflict = errors.New("writer lease range is held by another writer")
	ErrStale    = errors.New("writer lease is absent, revoked or expired")
	ErrCapacity = errors.New("writer lease capacity exhausted")
)

// Record is the durable ownership granted to one writer plan. Start and End
// are half-open byte offsets. Exclusive covers EOF-changing or whole-inode
// operations and conflicts with every range on the inode.
type Record struct {
	ID          string    `json:"id"`
	NamespaceID string    `json:"namespace_id"`
	FileID      uint64    `json:"file_id"`
	WriterID    string    `json:"writer_id"`
	SessionID   string    `json:"session_id"`
	HandleID    string    `json:"handle_id"`
	Start       int64     `json:"start"`
	End         int64     `json:"end"`
	Exclusive   bool      `json:"exclusive,omitempty"`
	Fence       uint64    `json:"fence"`
	Epoch       uint64    `json:"epoch"`
	Expires     time.Time `json:"expires"`
}

type Request struct {
	ID          string
	NamespaceID string
	FileID      uint64
	WriterID    string
	SessionID   string
	HandleID    string
	Start       int64
	End         int64
	Exclusive   bool
	TTL         time.Duration
}

type event struct {
	Version   int       `json:"version"`
	Operation string    `json:"operation"`
	Fence     uint64    `json:"fence"`
	Epoch     uint64    `json:"epoch"`
	Record    Record    `json:"record,omitempty"`
	Remove    []string  `json:"remove,omitempty"`
	Expires   time.Time `json:"expires,omitempty"`
	Reason    string    `json:"reason,omitempty"`
}

type state struct {
	leases  map[string]Record
	fence   uint64
	epoch   uint64
	applied uint64
}

type Manager struct {
	authority *authority.Authority
	max       int
	mu        sync.RWMutex
	state     state
}

// New registers the writerlease state machine. It must run before a weighted
// authority starts and after every other event domain is registered.
func New(a *authority.Authority, max int) (*Manager, error) {
	if a == nil {
		return nil, errors.New("writerlease authority required")
	}
	if max == 0 {
		max = DefaultMax
	}
	if max < 1 || max > 65536 {
		return nil, errors.New("writerlease capacity must be 1..65536")
	}
	m := &Manager{authority: a, max: max, state: state{leases: make(map[string]Record)}}
	if err := a.Register(Domain, m.apply); err != nil {
		return nil, err
	}
	if err := a.RegisterWatermark(Domain, m.AppliedSequence); err != nil {
		return nil, err
	}
	return m, nil
}

// Replay reconstructs this manager from committed writerlease events in an
// inactive authority journal. It is for offline restore validation, where the
// restored journal is present but no Raft runtime has replayed it yet. A live
// startup must leave replay to StartWeightedRaft so each event is applied once.
func (m *Manager) Replay(ctx context.Context) error {
	m.mu.RLock()
	applied, held := m.state.applied, len(m.state.leases)
	m.mu.RUnlock()
	if applied != 0 || held != 0 {
		return errors.New("writerlease replay requires a fresh state machine")
	}
	return m.authority.ReplayDomain(ctx, Domain)
}

func normalize(req Request) (Request, error) {
	if len(req.NamespaceID) > 256 || req.FileID == 0 || req.WriterID == "" || len(req.WriterID) > 512 || req.SessionID == "" || len(req.SessionID) > 128 || req.HandleID == "" || len(req.HandleID) > 128 {
		return req, errors.New("writerlease identity and namespace required")
	}
	if req.Start < 0 || req.End <= req.Start {
		return req, errors.New("writerlease range must be nonempty and nonnegative")
	}
	if req.TTL == 0 {
		req.TTL = 30 * time.Second
	}
	if req.TTL < MinTTL || req.TTL > MaxTTL {
		return req, errors.New("writerlease TTL must be 1s..5m")
	}
	if req.ID != "" && len(req.ID) > 128 {
		return req, errors.New("writerlease ID too long")
	}
	return req, nil
}

func rangesConflict(a, b Record) bool {
	if a.NamespaceID != b.NamespaceID || a.FileID != b.FileID {
		return false
	}
	if a.Exclusive || b.Exclusive {
		return true
	}
	return a.Start < b.End && b.Start < a.End
}

// Acquire appends one acquisition decision under the authority gate. Live
// conflicting leases are rejected; expired records are deterministically
// named in the event before the new record is installed.
func (m *Manager) Acquire(ctx context.Context, req Request) (Record, error) {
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
	record := Record{ID: req.ID, NamespaceID: req.NamespaceID, FileID: req.FileID, WriterID: req.WriterID, SessionID: req.SessionID, HandleID: req.HandleID, Start: req.Start, End: req.End, Exclusive: req.Exclusive}
	_, err = m.authority.Transact(ctx, Domain, func(context.Context, uint64) ([]byte, error) {
		now := time.Now().UTC()
		record.Expires = now.Add(req.TTL)
		m.mu.RLock()
		leases, fence, epoch := cloneState(m.state)
		m.mu.RUnlock()
		remove := make([]string, 0)
		reused := false
		for id, held := range leases {
			if !now.Before(held.Expires) {
				remove = append(remove, id)
				delete(leases, id)
				continue
			}
			if id == record.ID {
				if !sameOwner(record, held) {
					return nil, fmt.Errorf("%w: lease ID belongs to another owner", ErrConflict)
				}
				reused = true
				continue
			}
			if rangesConflict(record, held) {
				return nil, fmt.Errorf("%w: held by %s until %s", ErrConflict, held.ID, held.Expires.Format(time.RFC3339Nano))
			}
		}
		if !reused && len(leases) >= m.max {
			return nil, ErrCapacity
		}
		record.Fence, record.Epoch = fence, epoch+1
		e := event{Version: eventVersion, Operation: "acquire", Fence: fence, Epoch: record.Epoch, Record: record, Remove: remove}
		return json.Marshal(e)
	})
	if err != nil {
		return Record{}, err
	}
	return record, nil
}

// Renew extends only the exact currently active token. All replicas apply the
// leader-selected deadline as data; they never compare their own wall clocks.
func (m *Manager) Renew(ctx context.Context, id string, epoch uint64, ttl time.Duration) (Record, error) {
	if id == "" || epoch == 0 || ttl < MinTTL || ttl > MaxTTL {
		return Record{}, errors.New("invalid writerlease renewal")
	}
	var renewed Record
	_, err := m.authority.Transact(ctx, Domain, func(context.Context, uint64) ([]byte, error) {
		now := time.Now().UTC()
		m.mu.RLock()
		record, ok := m.state.leases[id]
		fence, next := m.state.fence, m.state.epoch+1
		m.mu.RUnlock()
		if !ok || record.Epoch != epoch || record.Fence != fence || !now.Before(record.Expires) {
			return nil, ErrStale
		}
		record.Expires, record.Epoch = now.Add(ttl), next
		renewed = record
		e := event{Version: eventVersion, Operation: "renew", Fence: fence, Epoch: next, Record: record}
		return json.Marshal(e)
	})
	return renewed, err
}

func (m *Manager) Release(ctx context.Context, id string, epoch uint64) error {
	_, err := m.revoke(ctx, id, epoch, "release")
	return err
}

func (m *Manager) Revoke(ctx context.Context, id string, epoch uint64, reason string) error {
	_, err := m.revoke(ctx, id, epoch, reason)
	return err
}

func (m *Manager) revoke(ctx context.Context, id string, epoch uint64, reason string) (uint64, error) {
	if id == "" || epoch == 0 {
		return 0, errors.New("invalid writerlease identity")
	}
	var next uint64
	_, err := m.authority.Transact(ctx, Domain, func(context.Context, uint64) ([]byte, error) {
		m.mu.RLock()
		record, ok := m.state.leases[id]
		fence, sequence := m.state.fence, m.state.epoch+1
		m.mu.RUnlock()
		if !ok || record.Epoch != epoch || record.Fence != fence {
			return nil, ErrStale
		}
		next = sequence
		e := event{Version: eventVersion, Operation: "release", Fence: fence, Epoch: sequence, Record: record, Reason: reason}
		return json.Marshal(e)
	})
	return next, err
}

// FenceAll revokes every old token by advancing the durable fence generation.
// A new serving Meta calls it before accepting client plans after activation.
func (m *Manager) FenceAll(ctx context.Context, reason string) (uint64, error) {
	var fence uint64
	_, err := m.authority.Transact(ctx, Domain, func(context.Context, uint64) ([]byte, error) {
		m.mu.RLock()
		current, sequence := m.state.fence, m.state.epoch+1
		m.mu.RUnlock()
		fence = current + 1
		e := event{Version: eventVersion, Operation: "fence", Fence: fence, Epoch: sequence, Reason: reason}
		return json.Marshal(e)
	})
	return fence, err
}

// Validate checks one token against the current applied lease state. It never
// acquires the authority gate, so a strict metadata engine can call it from an
// already serialized prepare without recursion.
func (m *Manager) Validate(_ context.Context, want Record) error {
	if want.ID == "" || want.Epoch == 0 {
		return ErrStale
	}
	now := time.Now()
	m.mu.RLock()
	got, ok := m.state.leases[want.ID]
	fence := m.state.fence
	m.mu.RUnlock()
	if !ok || !sameOwner(got, want) || want.Fence != fence || got.Fence != want.Fence || got.Epoch != want.Epoch || !now.Before(got.Expires) {
		return ErrStale
	}
	return nil
}

func sameOwner(a, b Record) bool {
	return a.ID == b.ID && a.NamespaceID == b.NamespaceID && a.FileID == b.FileID && a.WriterID == b.WriterID && a.SessionID == b.SessionID && a.HandleID == b.HandleID && a.Start == b.Start && a.End == b.End && a.Exclusive == b.Exclusive
}

func cloneState(in state) (map[string]Record, uint64, uint64) {
	leases := make(map[string]Record, len(in.leases))
	for id, record := range in.leases {
		leases[id] = record
	}
	return leases, in.fence, in.epoch
}

func (m *Manager) Snapshot() []Record {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]Record, 0, len(m.state.leases))
	for _, record := range m.state.leases {
		result = append(result, record)
	}
	return result
}

func (m *Manager) Fence() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.fence
}

// AppliedSequence is the last writerlease event applied by this replica. The
// state is reconstructed from the authority WAL, so this is a durable-domain
// watermark without a second native database.
func (m *Manager) AppliedSequence(context.Context) (uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.applied, nil
}

func (m *Manager) apply(_ context.Context, sequence uint64, payload []byte) error {
	var e event
	if err := json.Unmarshal(payload, &e); err != nil {
		return err
	}
	if e.Version != eventVersion || e.Epoch == 0 {
		return errors.New("unsupported writerlease event")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if e.Epoch != m.state.epoch+1 || (e.Operation != "fence" && e.Fence != m.state.fence) {
		return errors.New("writerlease event sequence or fence mismatch")
	}
	switch e.Operation {
	case "acquire":
		for _, id := range e.Remove {
			delete(m.state.leases, id)
		}
		if e.Record.ID == "" || e.Record.Fence != e.Fence || e.Record.Epoch != e.Epoch || e.Record.Expires.IsZero() {
			return errors.New("invalid writerlease acquisition")
		}
		for _, held := range m.state.leases {
			if held.ID == e.Record.ID {
				continue
			}
			if rangesConflict(e.Record, held) {
				return errors.New("writerlease acquisition overlaps applied lease")
			}
		}
		if old, exists := m.state.leases[e.Record.ID]; exists {
			if !sameOwner(old, e.Record) {
				return ErrConflict
			}
		} else if len(m.state.leases) >= m.max {
			return ErrCapacity
		}
		m.state.leases[e.Record.ID] = e.Record
	case "renew":
		old, ok := m.state.leases[e.Record.ID]
		if !ok || !sameOwner(old, e.Record) || e.Record.Epoch != e.Epoch || e.Record.Fence != e.Fence || !e.Record.Expires.After(old.Expires) {
			return ErrStale
		}
		m.state.leases[e.Record.ID] = e.Record
	case "release":
		old, ok := m.state.leases[e.Record.ID]
		if !ok || !sameOwner(old, e.Record) || old.Epoch != e.Record.Epoch || old.Fence != e.Fence {
			return ErrStale
		}
		delete(m.state.leases, e.Record.ID)
	case "fence":
		if e.Fence != m.state.fence+1 {
			return errors.New("writerlease fence did not advance exactly once")
		}
		m.state.fence = e.Fence
		m.state.leases = make(map[string]Record)
	default:
		return errors.New("unknown writerlease operation")
	}
	m.state.epoch = e.Epoch
	m.state.applied = sequence
	return nil
}
