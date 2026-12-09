package writerlease

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

const snapshotVersion = 1

// SnapshotState is the complete writerlease state-machine image. It includes
// the domain-global event epoch and fence, which cannot be reconstructed from
// the active lease list alone. Expires values are absolute deadlines from the
// leader's ratcheted lease clock. Apply and restore treat them as data and
// never substitute a replica's local clock.
type SnapshotState struct {
	Version int      `json:"version"`
	Leases  []Record `json:"leases"`
	Fence   uint64   `json:"fence"`
	Epoch   uint64   `json:"epoch"`
	Applied uint64   `json:"applied"`
}

// CaptureSnapshot serializes the complete state at the Authority-selected
// writerlease watermark. The expected applied value prevents a participant
// from pairing one domain image with a different Authority prefix.
func (m *Manager) CaptureSnapshot(ctx context.Context, cut authority.SnapshotDomain) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cut.Version != authority.SnapshotDomainVersion || cut.Domain != Domain {
		return nil, fmt.Errorf("%w: invalid writerlease snapshot cut", ErrInvalid)
	}
	image := m.SnapshotState()
	if image.Applied != cut.Applied {
		return nil, fmt.Errorf("%w: writerlease applied watermark differs from snapshot cut", ErrInvalid)
	}
	return json.Marshal(image)
}

// Fresh reports an empty writerlease manager that can accept this exact
// domain image at startup. It independently decodes and validates the complete
// payload (version, watermark agreement, fence/epoch/lease invariants) without
// changing any state. Any malformed or mismatched image fails closed; a
// non-empty manager returns false so Authority keeps the ordinary exact-state
// restore requirements.
func (m *Manager) Fresh(ctx context.Context, image authority.SnapshotDomain) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if image.Version != authority.SnapshotDomainVersion || image.Domain != Domain {
		return false, fmt.Errorf("%w: invalid writerlease snapshot domain", ErrInvalid)
	}
	if len(image.Payload) == 0 {
		return false, fmt.Errorf("%w: empty writerlease snapshot payload", ErrInvalid)
	}
	var state SnapshotState
	decoder := json.NewDecoder(bytes.NewReader(image.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return false, fmt.Errorf("%w: decode writerlease snapshot: %v", ErrInvalid, err)
	}
	if state.Applied != image.Applied {
		return false, fmt.Errorf("%w: writerlease payload watermark differs from snapshot cut", ErrInvalid)
	}
	if err := m.validateSnapshotState(state); err != nil {
		return false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.applied == 0 && m.state.epoch == 0 && m.state.fence == 0 && len(m.state.leases) == 0, nil
}

// RestoreSnapshot validates and installs the writerlease participant payload.
// A fresh manager is mandatory; the Authority callback supplies the same
// domain-applied value that CaptureSnapshot received.
func (m *Manager) RestoreSnapshot(ctx context.Context, image authority.SnapshotDomain) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if image.Version != authority.SnapshotDomainVersion || image.Domain != Domain {
		return fmt.Errorf("%w: invalid writerlease snapshot domain", ErrInvalid)
	}
	var state SnapshotState
	if err := json.Unmarshal(image.Payload, &state); err != nil {
		return fmt.Errorf("%w: decode writerlease snapshot: %v", ErrInvalid, err)
	}
	if state.Applied != image.Applied {
		return fmt.Errorf("%w: writerlease payload watermark differs from snapshot cut", ErrInvalid)
	}
	proof, scoped, err := authority.SnapshotStartupReplay(ctx, image)
	if err != nil {
		return err
	}
	if scoped {
		// HashiCorp's native reconciliation has already rebuilt WAL-only RAM
		// through the original durable cut. Reconstruct independently from the
		// older snapshot plus its verified tail; never rewind that RAM image.
		return m.verifyStartupSnapshotReplay(ctx, state, proof)
	}
	return m.RestoreSnapshotState(state)
}

func (m *Manager) verifyStartupSnapshotReplay(ctx context.Context, image SnapshotState, proof authority.SnapshotStartupReplayProof) error {
	if proof.Version != 1 || proof.Applied < image.Applied {
		return fmt.Errorf("%w: invalid writerlease startup replay cut", ErrInvalid)
	}
	shadow := &Manager{max: m.max, now: m.now, state: state{leases: make(map[string]Record)}}
	if err := shadow.RestoreSnapshotState(image); err != nil {
		return err
	}
	previous := image.Applied
	for _, entry := range proof.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Domain != Domain || entry.Decision != "commit" || entry.Sequence <= previous || entry.Sequence > proof.Applied {
			return fmt.Errorf("%w: invalid writerlease startup replay entry", ErrInvalid)
		}
		if err := shadow.apply(ctx, entry.Sequence, entry.Payload); err != nil {
			return err
		}
		previous = entry.Sequence
	}
	if previous != proof.Applied {
		return fmt.Errorf("%w: incomplete writerlease startup replay", ErrInvalid)
	}
	expected := shadow.SnapshotState()
	actual := m.SnapshotState()
	want, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	got, err := json.Marshal(actual)
	if err != nil {
		return err
	}
	if actual.Applied != proof.Applied || !bytes.Equal(want, got) {
		return fmt.Errorf("%w: writerlease startup contents differ from snapshot and tail", ErrInvalid)
	}
	return ctx.Err()
}

// SnapshotState captures one consistent applied view. Leases are sorted by ID
// so equal states have a deterministic serialization.
func (m *Manager) SnapshotState() SnapshotState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := SnapshotState{
		Version: snapshotVersion,
		Leases:  make([]Record, 0, len(m.state.leases)),
		Fence:   m.state.fence,
		Epoch:   m.state.epoch,
		Applied: m.state.applied,
	}
	for _, record := range m.state.leases {
		result.Leases = append(result.Leases, record)
	}
	sort.Slice(result.Leases, func(i, j int) bool { return result.Leases[i].ID < result.Leases[j].ID })
	return result
}

// RestoreSnapshotState installs a complete image only into a fresh manager.
// Accepting a second image would make fence/epoch/applied rollback possible.
// The caller must restore before Raft replay starts; tail events are then
// applied normally from their greater Authority sequence numbers.
func (m *Manager) RestoreSnapshotState(image SnapshotState) error {
	if err := m.validateSnapshotState(image); err != nil {
		return err
	}
	leases := make(map[string]Record, len(image.Leases))
	for _, record := range image.Leases {
		leases[record.ID] = record
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state.applied != 0 || m.state.epoch != 0 || m.state.fence != 0 || len(m.state.leases) != 0 {
		return fmt.Errorf("%w: writerlease snapshot restore requires a fresh state machine", ErrInvalid)
	}
	m.state = state{
		leases:  leases,
		fence:   image.Fence,
		epoch:   image.Epoch,
		applied: image.Applied,
	}
	return nil
}

func (m *Manager) validateSnapshotState(image SnapshotState) error {
	if image.Version != snapshotVersion {
		return fmt.Errorf("%w: unsupported writerlease snapshot version %d", ErrInvalid, image.Version)
	}
	if len(image.Leases) > m.max {
		return fmt.Errorf("%w: writerlease snapshot exceeds capacity", ErrInvalid)
	}
	if image.Applied == 0 && (image.Epoch != 0 || len(image.Leases) != 0) {
		return fmt.Errorf("%w: empty writerlease snapshot carries state", ErrInvalid)
	}
	if image.Applied != 0 && image.Epoch == 0 {
		return fmt.Errorf("%w: applied writerlease snapshot has no event epoch", ErrInvalid)
	}
	if image.Fence > image.Epoch || image.Applied < image.Epoch {
		return fmt.Errorf("%w: writerlease snapshot watermark regresses event history", ErrInvalid)
	}
	seen := make(map[string]Record, len(image.Leases))
	for _, record := range image.Leases {
		if err := validateSnapshotRecord(record, image); err != nil {
			return err
		}
		if previous, duplicate := seen[record.ID]; duplicate {
			return fmt.Errorf("%w: duplicate writerlease snapshot ID %q (%+v, %+v)", ErrInvalid, record.ID, previous, record)
		}
		for _, held := range seen {
			if rangesConflict(record, held) {
				return fmt.Errorf("%w: writerlease snapshot ranges overlap: %q and %q", ErrInvalid, record.ID, held.ID)
			}
		}
		seen[record.ID] = record
	}
	return nil
}

func validateSnapshotRecord(record Record, image SnapshotState) error {
	if record.ID == "" || len(record.ID) > 128 ||
		len(record.NamespaceID) > 256 || record.FileID == 0 ||
		record.WriterID == "" || len(record.WriterID) > 512 ||
		record.SessionID == "" || len(record.SessionID) > 128 ||
		record.HandleID == "" || len(record.HandleID) > 128 {
		return fmt.Errorf("%w: invalid writerlease snapshot identity %q", ErrInvalid, record.ID)
	}
	if record.Start < 0 || record.End <= record.Start {
		return fmt.Errorf("%w: invalid writerlease snapshot range for %q", ErrInvalid, record.ID)
	}
	if record.Fence != image.Fence || record.Epoch == 0 || record.Epoch > image.Epoch || record.Expires.IsZero() {
		return fmt.Errorf("%w: invalid writerlease snapshot token %q", ErrInvalid, record.ID)
	}
	return nil
}
