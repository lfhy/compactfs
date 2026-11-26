// Package writerlease implements durable, range-scoped writer leases in the
// shared authority log. Lease validation is a metadata commit precondition, so
// revocation and mapping publication share one linearization gate.
package writerlease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

const (
	Domain             = "writer-lease"
	eventVersion       = 1
	revokeEventVersion = 2
	DefaultMax         = 4096
	DefaultListLimit   = 256
	MaxReasonBytes     = 512
	MinTTL             = time.Second
	MaxTTL             = 5 * time.Minute
)

var (
	ErrConflict = errors.New("writer lease range is held by another writer")
	ErrStale    = errors.New("writer lease is absent, revoked or expired")
	ErrCapacity = errors.New("writer lease capacity exhausted")
	ErrInvalid  = errors.New("invalid writer lease request")

	errNoMatch = errors.New("writer lease selection matched no active lease")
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

// Span selects active leases whose half-open byte ranges overlap it.
type Span struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

// Selector narrows a product-side lease operation. An empty selector lists all
// leases; revocation requires at least one predicate. FileID and Span require a
// NamespaceID because inode and byte numbering are namespace-local.
type Selector struct {
	NamespaceID string `json:"namespace_id,omitempty"`
	FileID      uint64 `json:"file_id,omitempty"`
	WriterID    string `json:"writer_id,omitempty"`
	SessionID   string `json:"session_id,omitempty"`
	HandleID    string `json:"handle_id,omitempty"`
	Range       *Span  `json:"range,omitempty"`
}

// RevokeRequest is either an exact token revoke (ID/Epoch/Fence) or a selector
// revoke. The selector is evaluated inside the same Authority prepare as the
// mutation, so a concurrent Renew cannot create a check-then-revoke gap.
type RevokeRequest struct {
	ID       string   `json:"id,omitempty"`
	Epoch    uint64   `json:"epoch,omitempty"`
	Fence    uint64   `json:"fence,omitempty"`
	Selector Selector `json:"selector,omitempty"`
	Reason   string   `json:"reason"`
}

type RevokeResult struct {
	Revoked int    `json:"revoked"`
	Epoch   uint64 `json:"epoch"`
	Fence   uint64 `json:"fence"`
}

type FenceRequest struct {
	ExpectedFence uint64 `json:"expected_fence,omitempty"`
	Reason        string `json:"reason"`
}

type FenceResult struct {
	Fence uint64 `json:"fence"`
	Epoch uint64 `json:"epoch"`
}

type ListResult struct {
	Leases []Record `json:"leases"`
	Epoch  uint64   `json:"epoch"`
	Fence  uint64   `json:"fence"`
}

type event struct {
	Version   int       `json:"version"`
	Operation string    `json:"operation"`
	Fence     uint64    `json:"fence"`
	Epoch     uint64    `json:"epoch"`
	Record    Record    `json:"record,omitempty"`
	Targets   []Record  `json:"targets,omitempty"`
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
	now       func() time.Time
	mu        sync.RWMutex
	state     state
}

// New registers the writerlease state machine. It must run before a weighted
// authority starts and after every other event domain is registered.
func New(a *authority.Authority, max int) (*Manager, error) {
	clock := newRatchetLeaseClock(newSystemLeaseTimeSource())
	return newManager(a, max, clock.Now)
}

func newManager(a *authority.Authority, max int, now func() time.Time) (*Manager, error) {
	if a == nil {
		return nil, errors.New("writerlease authority required")
	}
	if now == nil {
		return nil, errors.New("writerlease clock required")
	}
	if max == 0 {
		max = DefaultMax
	}
	if max < 1 || max > 65536 {
		return nil, errors.New("writerlease capacity must be 1..65536")
	}
	m := &Manager{authority: a, max: max, now: now, state: state{leases: make(map[string]Record)}}
	if err := a.Register(Domain, m.apply); err != nil {
		return nil, err
	}
	if err := a.RegisterWatermark(Domain, m.AppliedSequence); err != nil {
		return nil, err
	}
	if err := a.RegisterSnapshotParticipant(Domain, authority.SnapshotParticipant{
		Capture: m.CaptureSnapshot,
		Restore: m.RestoreSnapshot,
	}); err != nil {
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

func normalizeReason(reason string) (string, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" || len(reason) > MaxReasonBytes {
		return "", fmt.Errorf("%w: reason must be 1..%d bytes", ErrInvalid, MaxReasonBytes)
	}
	return reason, nil
}

func normalizeSelector(sel Selector, required bool) (Selector, error) {
	if len(sel.NamespaceID) > 256 || len(sel.WriterID) > 512 || len(sel.SessionID) > 128 || len(sel.HandleID) > 128 {
		return sel, fmt.Errorf("%w: selector identity is too long", ErrInvalid)
	}
	if sel.Range != nil && (sel.Range.Start < 0 || sel.Range.End <= sel.Range.Start) {
		return sel, fmt.Errorf("%w: selector range must be nonempty and nonnegative", ErrInvalid)
	}
	if (sel.FileID != 0 || sel.Range != nil) && sel.NamespaceID == "" {
		return sel, fmt.Errorf("%w: file or range selector requires namespace", ErrInvalid)
	}
	if required && selectorEmpty(sel) {
		return sel, fmt.Errorf("%w: at least one selector predicate is required", ErrInvalid)
	}
	return sel, nil
}

func selectorEmpty(sel Selector) bool {
	return sel.NamespaceID == "" && sel.FileID == 0 && sel.WriterID == "" && sel.SessionID == "" && sel.HandleID == "" && sel.Range == nil
}

func selectorMatches(sel Selector, record Record) bool {
	if sel.NamespaceID != "" && record.NamespaceID != sel.NamespaceID ||
		sel.FileID != 0 && record.FileID != sel.FileID ||
		sel.WriterID != "" && record.WriterID != sel.WriterID ||
		sel.SessionID != "" && record.SessionID != sel.SessionID ||
		sel.HandleID != "" && record.HandleID != sel.HandleID {
		return false
	}
	return sel.Range == nil || sel.Range.Start < record.End && record.Start < sel.Range.End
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

// Acquire appends one acquisition decision under the authority gate. Lease TTL
// and expiry checks use the manager's ratcheted clock; conflicting leases are
// rejected and expired records are deterministically named in the event before
// the new record is installed.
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
		now := m.now()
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
// leader-selected deadline as data; they never compare their own clocks, and
// the leader computes the new deadline from its ratcheted lease clock.
func (m *Manager) Renew(ctx context.Context, id string, epoch uint64, ttl time.Duration) (Record, error) {
	if id == "" || epoch == 0 || ttl < MinTTL || ttl > MaxTTL {
		return Record{}, errors.New("invalid writerlease renewal")
	}
	var renewed Record
	_, err := m.authority.Transact(ctx, Domain, func(context.Context, uint64) ([]byte, error) {
		now := m.now()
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

// RevokeSelection performs an exact-token or selector-based revoke in one
// Authority prepare. The returned epoch is the writerlease event epoch assigned
// to the committed revoke; Fence is the authorization generation in force.
func (m *Manager) RevokeSelection(ctx context.Context, req RevokeRequest) (RevokeResult, error) {
	reason, err := normalizeReason(req.Reason)
	if err != nil {
		return RevokeResult{}, err
	}
	if req.ID != "" {
		if req.Epoch == 0 || !selectorEmpty(req.Selector) {
			return RevokeResult{}, fmt.Errorf("%w: exact revoke requires ID, epoch and no selector", ErrInvalid)
		}
		if len(req.ID) > 128 {
			return RevokeResult{}, fmt.Errorf("%w: writerlease ID too long", ErrInvalid)
		}
	} else if req.Epoch != 0 || req.Fence != 0 {
		return RevokeResult{}, fmt.Errorf("%w: selector revoke has no expected token", ErrInvalid)
	}
	if req.ID == "" {
		if _, err := normalizeSelector(req.Selector, true); err != nil {
			return RevokeResult{}, err
		}
	}
	var result RevokeResult
	_, err = m.authority.Transact(ctx, Domain, func(context.Context, uint64) ([]byte, error) {
		now := m.now()
		m.mu.RLock()
		fence, epoch := m.state.fence, m.state.epoch
		targets := make([]Record, 0)
		if req.ID != "" {
			record, ok := m.state.leases[req.ID]
			if !ok || record.Epoch != req.Epoch || req.Fence != 0 && (record.Fence != req.Fence || req.Fence != fence) || !now.Before(record.Expires) {
				m.mu.RUnlock()
				return nil, ErrStale
			}
			targets = append(targets, record)
		} else {
			for _, record := range m.state.leases {
				if now.Before(record.Expires) && selectorMatches(req.Selector, record) {
					targets = append(targets, record)
				}
			}
		}
		m.mu.RUnlock()
		result = RevokeResult{Revoked: len(targets), Epoch: epoch, Fence: fence}
		if len(targets) == 0 {
			return nil, errNoMatch
		}
		sort.Slice(targets, func(i, j int) bool { return targets[i].ID < targets[j].ID })
		result.Epoch = epoch + 1
		e := event{Version: revokeEventVersion, Operation: "revoke", Fence: fence, Epoch: result.Epoch, Targets: targets, Reason: reason}
		return json.Marshal(e)
	})
	if errors.Is(err, errNoMatch) {
		return result, nil
	}
	return result, err
}

// FenceExpected advances the durable fence only if the caller observed the
// current generation (when expected is nonzero). It is used by the product
// administrator and remains linearized with lease validation and metadata
// commits by the shared Authority gate.
func (m *Manager) FenceExpected(ctx context.Context, expected uint64, reason string) (FenceResult, error) {
	reason, err := normalizeReason(reason)
	if err != nil {
		return FenceResult{}, err
	}
	var result FenceResult
	_, err = m.authority.Transact(ctx, Domain, func(context.Context, uint64) ([]byte, error) {
		m.mu.RLock()
		current, sequence := m.state.fence, m.state.epoch+1
		m.mu.RUnlock()
		if expected != 0 && current != expected {
			return nil, ErrStale
		}
		result = FenceResult{Fence: current + 1, Epoch: sequence}
		e := event{Version: eventVersion, Operation: "fence", Fence: result.Fence, Epoch: sequence, Reason: reason}
		return json.Marshal(e)
	})
	return result, err
}

// List reads one barrier-ordered view of active leases. It is diagnostic and
// never used for a later mutation decision; RevokeSelection evaluates its
// selector under the same prepare gate as the mutation.
func (m *Manager) List(ctx context.Context, selector Selector, limit int) (ListResult, error) {
	selector, err := normalizeSelector(selector, false)
	if err != nil {
		return ListResult{}, err
	}
	if limit == 0 {
		limit = DefaultListLimit
	}
	if limit < 1 || limit > DefaultMax {
		return ListResult{}, fmt.Errorf("%w: list limit must be 1..%d", ErrInvalid, DefaultMax)
	}
	var result ListResult
	err = m.authority.ViewBarrier(ctx, func(authority.Status) error {
		now := m.now()
		m.mu.RLock()
		defer m.mu.RUnlock()
		result.Epoch, result.Fence = m.state.epoch, m.state.fence
		for _, record := range m.state.leases {
			if now.Before(record.Expires) && selectorMatches(selector, record) {
				result.Leases = append(result.Leases, record)
			}
		}
		return nil
	})
	if err != nil {
		return ListResult{}, err
	}
	sort.Slice(result.Leases, func(i, j int) bool {
		a, b := result.Leases[i], result.Leases[j]
		if a.NamespaceID != b.NamespaceID {
			return a.NamespaceID < b.NamespaceID
		}
		if a.FileID != b.FileID {
			return a.FileID < b.FileID
		}
		if a.Start != b.Start {
			return a.Start < b.Start
		}
		return a.ID < b.ID
	})
	if len(result.Leases) > limit {
		result.Leases = result.Leases[:limit]
	}
	return result, nil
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
	result, err := m.FenceExpected(ctx, 0, reason)
	return result.Fence, err
}

// Validate checks one token against the current applied lease state. It never
// acquires the authority gate, so a strict metadata engine can call it from an
// already serialized prepare without recursion. Expiry uses the same ratcheted
// clock as Acquire and Renew, so a backward wall step cannot revive a token and
// a forward wall or suspend catches existing leases up conservatively.
func (m *Manager) Validate(_ context.Context, want Record) error {
	if want.ID == "" || want.Epoch == 0 {
		return ErrStale
	}
	now := m.now()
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
	if (e.Version != eventVersion && e.Version != revokeEventVersion) || e.Operation == "revoke" && e.Version != revokeEventVersion || e.Version == revokeEventVersion && e.Operation != "revoke" || e.Epoch == 0 {
		return errors.New("unsupported writerlease event")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Authority has verified the journal hash and decision before invoking
	// Apply. HashiCorp startup can deliver the same entry again after native
	// reconciliation rebuilt it from the committed journal.
	if sequence > 0 && sequence <= m.state.applied {
		return nil
	}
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
	case "revoke":
		if len(e.Targets) == 0 || strings.TrimSpace(e.Reason) == "" || len(e.Reason) > MaxReasonBytes {
			return errors.New("invalid writerlease revoke")
		}
		seen := make(map[string]struct{}, len(e.Targets))
		for _, target := range e.Targets {
			if target.ID == "" || target.Epoch == 0 || target.Fence != e.Fence {
				return errors.New("invalid writerlease revoke target")
			}
			if _, duplicate := seen[target.ID]; duplicate {
				return errors.New("duplicate writerlease revoke target")
			}
			seen[target.ID] = struct{}{}
			old, ok := m.state.leases[target.ID]
			if !ok || !sameOwner(old, target) || old.Epoch != target.Epoch || old.Fence != target.Fence {
				return ErrStale
			}
		}
		for _, target := range e.Targets {
			delete(m.state.leases, target.ID)
		}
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
