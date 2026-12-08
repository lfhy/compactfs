package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"sort"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

// HashiCorpApplicationCut contains the persisted application frontier, not the
// changing role/term/readiness projected by Authority.Status. DomainApplied is
// an owned copy. It does not contain the historical journal or native values.
type HashiCorpApplicationCut struct {
	Version       int               `json:"version"`
	ClusterID     string            `json:"cluster_id"`
	NodeID        string            `json:"node_id"`
	PeerNodeID    string            `json:"peer_node_id"`
	Incarnation   string            `json:"incarnation"`
	Epoch         uint64            `json:"epoch"`
	Last          uint64            `json:"last"`
	Committed     uint64            `json:"committed"`
	Applied       uint64            `json:"applied"`
	HeadHash      string            `json:"head_hash"`
	DomainApplied map[string]uint64 `json:"domain_applied,omitempty"`
}

// HashiCorpFSMCut is the last durable FSM callback/restore watermark. Barrier
// and noop logs do not invoke Authority.Apply, so Index may precede the Raft
// applied index. A snapshot watermark does not validate snapshot files or prove
// coverage of missing Raft logs.
type HashiCorpFSMCut struct {
	Index         uint64 `json:"index"`
	Term          uint64 `json:"term"`
	Kind          string `json:"kind"`
	PayloadSHA256 string `json:"payload_sha256"`
	Sequence      uint64 `json:"sequence"`
	HeadHash      string `json:"head_hash,omitempty"`
}

// HashiCorpObservation joins one stable local application cut with an owned,
// single-transaction Raft store observation after a real quorum/FSM barrier.
// RaftBefore and RaftAfter are separate volatile observations bracketing the
// store read; they are not a cross-database atomic snapshot or a leadership
// lease. All returned slices/maps belong to the caller. SHA256 binds the whole
// versioned returned value except SHA256 itself; it is not a signature.
//
// Snapshot files/coverage, historical journal verification, native contents,
// migration receipt/hold/release, authorized activation transitions and the
// product's service-ready boundary are excluded. This observation cannot by
// itself authorize serving or replace an offline inventory/rollback check.
type HashiCorpObservation struct {
	Version          uint32                         `json:"version"`
	Records          uint64                         `json:"records"`
	Bytes            uint64                         `json:"bytes"`
	Application      HashiCorpApplicationCut        `json:"application"`
	Head             *Entry                         `json:"head,omitempty"`
	FSMPresent       bool                           `json:"fsm_present"`
	FSM              HashiCorpFSMCut                `json:"fsm"`
	Control          *SnapshotFenceControl          `json:"control,omitempty"`
	FSMLogMatched    bool                           `json:"fsm_log_matched"`
	NativeWatermarks map[string]uint64              `json:"native_watermarks"`
	RaftBefore       hashicorpraft.Status           `json:"raft_before"`
	Store            hashicorpraft.StoreObservation `json:"store"`
	RaftAfter        hashicorpraft.Status           `json:"raft_after"`
	SHA256           string                         `json:"sha256,omitempty"`
}

// ObserveHashiCorp observes the already owned live databases. It takes the
// existing Authority gate, waits for an actual ReadBarrier future, then keeps
// the application Apply lock while reading persisted state/FSM/head in one
// bbolt transaction, checking every registered native watermark and observing
// the Node's store. Native readers must not call back into Authority. Existing
// local locks protect ownership/application stability, not distributed consensus.
// The barrier durably appends a Raft log; this is not a side-effect-free Status.
//
// Limits count state, optional FSM/head/control key/value records, each native
// domain name plus uint64 watermark, and every raw Raft store key/value. They
// are mandatory and share raftstore's hard caps. Cancellation cannot interrupt
// waiting for a mutex/bbolt transaction or a native reader that ignores ctx.
// Every error returns a wholly zero observation, even after a successful read.
func (a *Authority) ObserveHashiCorp(ctx context.Context, limits raftstore.ObservationLimits) (HashiCorpObservation, error) {
	var zero HashiCorpObservation
	if ctx == nil {
		return zero, errors.New("authority: nil observation context")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if limits.Records == 0 || limits.Records > raftstore.MaxObservationRecords || limits.Bytes == 0 || limits.Bytes > raftstore.MaxObservationBytes {
		return zero, fmt.Errorf("%w: invalid Authority observation bounds", raftstore.ErrObservationLimit)
	}
	if a == nil {
		return zero, ErrClosed
	}
	if err := a.acquire(ctx); err != nil {
		return zero, err
	}
	defer a.release()
	r, err := a.hashicorpRuntime()
	if err != nil {
		return zero, err
	}
	if err := a.validateHashiCorpObservationIdentity(r.node.Identity()); err != nil {
		return zero, err
	}
	initial := r.node.Status()
	if err := a.hashicorpObservationAdmission(ctx, r, initial, 0); err != nil {
		return zero, err
	}
	term := initial.Term
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	if err := r.node.ReadBarrier(call); err != nil {
		return zero, mapHashicorpLeadershipError(err)
	}
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	out := HashiCorpObservation{Version: 1, RaftBefore: r.node.Status()}
	if err := a.hashicorpObservationAdmission(call, r, out.RaftBefore, term); err != nil {
		return zero, err
	}
	charge := func(key, value []byte) error {
		if out.Records == limits.Records || uint64(len(key)) > limits.Bytes-out.Bytes || uint64(len(value)) > limits.Bytes-out.Bytes-uint64(len(key)) {
			return raftstore.ErrObservationLimit
		}
		out.Records++
		out.Bytes += uint64(len(key)) + uint64(len(value))
		return call.Err()
	}
	if err := a.db.View(func(tx *bolt.Tx) error {
		return a.observeHashiCorpApplication(call, tx, &out, charge)
	}); err != nil {
		return zero, err
	}
	a.mu.RLock()
	if uint64(len(a.domains)) > limits.Records-out.Records {
		a.mu.RUnlock()
		return zero, raftstore.ErrObservationLimit
	}
	readers := make(map[string]func(context.Context) (uint64, error), len(a.domains))
	for domain := range a.domains {
		readers[domain] = a.watermarks[domain]
	}
	a.mu.RUnlock()
	names := make([]string, 0, len(readers))
	for domain, read := range readers {
		if read == nil {
			return zero, fmt.Errorf("%w: no native watermark reader for domain %q", ErrNotReady, domain)
		}
		names = append(names, domain)
	}
	for domain := range out.Application.DomainApplied {
		if readers[domain] == nil {
			return zero, fmt.Errorf("%w: application domain %q is not registered", ErrDiverged, domain)
		}
	}
	sort.Strings(names)
	out.NativeWatermarks = make(map[string]uint64, len(names))
	for _, domain := range names {
		if err := charge([]byte(domain), make([]byte, 8)); err != nil {
			return zero, err
		}
		sequence, err := readers[domain](call)
		if err != nil {
			return zero, err
		}
		if sequence != out.Application.DomainApplied[domain] {
			return zero, fmt.Errorf("%w: native domain %q sequence %d differs from application %d", ErrDiverged, domain, sequence, out.Application.DomainApplied[domain])
		}
		out.NativeWatermarks[domain] = sequence
	}
	remaining := raftstore.ObservationLimits{Records: limits.Records - out.Records, Bytes: limits.Bytes - out.Bytes}
	if remaining.Records == 0 || remaining.Bytes == 0 {
		return zero, raftstore.ErrObservationLimit
	}
	out.Store, err = r.node.ObserveStore(call, remaining)
	if err != nil {
		return zero, err
	}
	out.Records += out.Store.Store.Records
	out.Bytes += out.Store.Store.Bytes
	if err := a.matchHashiCorpObservedFSM(&out); err != nil {
		return zero, err
	}
	out.RaftAfter = r.node.Status()
	if err := a.hashicorpObservationAdmission(call, r, out.RaftAfter, term); err != nil {
		return zero, err
	}
	canonical, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	digest := sha256.Sum256(append([]byte("compactfs-authority-hashicorp-observation-v1\x00"), canonical...))
	out.SHA256 = hex.EncodeToString(digest[:])
	if err := call.Err(); err != nil {
		return zero, err
	}
	return out, nil
}

func (a *Authority) hashicorpObservationAdmission(ctx context.Context, r *authorityHashiCorpRaft, v hashicorpraft.Status, term uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.migrationFenced() || a.migrationFencePending.Load() {
		return ErrMigrationFenced
	}
	if r.suspended.Load() || r.poisoned() != nil {
		return ErrNotReady
	}
	if !v.Started || v.State != "Leader" || v.Term == 0 || v.NodeID != a.cfg.NodeID || v.LeaderID != a.cfg.NodeID || (term != 0 && v.Term != term) {
		return ErrNotLeader
	}
	return nil
}

func (a *Authority) observeHashiCorpApplication(ctx context.Context, tx *bolt.Tx, out *HashiCorpObservation, charge func([]byte, []byte) error) error {
	state, fsm, entries := tx.Bucket(stateBucket), tx.Bucket(fsmBucket), tx.Bucket(entriesBucket)
	if state == nil || fsm == nil || entries == nil {
		return fmt.Errorf("%w: observation requires state, FSM and journal buckets", ErrDiverged)
	}
	raw := state.Get(stateKey)
	if raw == nil {
		return fmt.Errorf("%w: missing observed application state", ErrDiverged)
	}
	if err := charge(stateKey, raw); err != nil {
		return err
	}
	var disk Status
	if err := decodeHashiCorpObservedJSON(raw, &disk); err != nil {
		return fmt.Errorf("%w: observed application state: %v", ErrDiverged, err)
	}
	cut := hashicorpApplicationCut(disk)
	ramState := a.journalStatus()
	ram := hashicorpApplicationCut(ramState)
	if disk.Version != Version || disk.ClusterID != a.cfg.ClusterID || disk.NodeID != a.cfg.NodeID || disk.PeerNodeID != a.cfg.PeerNodeID || disk.Incarnation != a.cfg.Incarnation || disk.Epoch != a.cfg.Epoch || disk.Consensus != string(EngineHashiCorpRaft) || disk.Pending || ramState.Pending || disk.FenceID != "" || disk.Last != disk.Committed || disk.Applied != disk.Committed || !equalHashiCorpApplicationCuts(cut, ram) {
		return fmt.Errorf("%w: observed persisted/RAM application cut differs or is incomplete", ErrDiverged)
	}
	out.Application = cut
	raw = fsm.Get([]byte(raftFSMWatermarkKey))
	if raw == nil {
		// Fresh empty groups need not have invoked any application FSM callback:
		// the engine's bootstrap config, noops and barriers can exist without one.
		// A nonempty journal must always have its original durable watermark.
		if cut.Last != 0 {
			return fmt.Errorf("%w: missing observed FSM watermark", ErrRaftFSMWatermark)
		}
	} else {
		if err := charge([]byte(raftFSMWatermarkKey), raw); err != nil {
			return err
		}
		wm, err := decodeRaftWatermark(raw)
		if err != nil {
			return err
		}
		if err := decodeHashiCorpObservedJSON(raw, &wm); err != nil {
			return fmt.Errorf("%w: %v", ErrRaftFSMWatermark, err)
		}
		if wm.Sequence != cut.Applied || wm.HeadHash != cut.HeadHash || wm.Index > out.RaftBefore.Commit || wm.Index > out.RaftBefore.Applied || wm.Term > out.RaftBefore.Term || (wm.Kind != "command" && wm.Kind != "configuration" && wm.Kind != "snapshot") || !isLowerHex(wm.PayloadSHA256, sha256.Size*2) {
			return fmt.Errorf("%w: observed FSM contradicts application/Raft cut", ErrRaftFSMWatermark)
		}
		out.FSMPresent = true
		out.FSM = HashiCorpFSMCut{Index: wm.Index, Term: wm.Term, Kind: wm.Kind, PayloadSHA256: wm.PayloadSHA256, Sequence: wm.Sequence, HeadHash: wm.HeadHash}
	}
	if control := tx.Bucket(migrationControlBucket); control != nil {
		if raw := control.Get(migrationControlKey); raw != nil {
			if !out.FSMPresent {
				return fmt.Errorf("%w: control marker has no FSM watermark", ErrRaftFSMWatermark)
			}
			if err := charge(migrationControlKey, raw); err != nil {
				return err
			}
			var record migrationFenceControlRecord
			if err := decodeDurableMigrationFenceControl(raw, &record); err != nil {
				return fmt.Errorf("%w: observed control marker: %v", ErrDiverged, err)
			}
			// Only local HashiCorp control records share this FSM's index
			// space. A migrated weighted/paired provenance record retains
			// its source indexes and must not be compared to target Raft.
			if record.Engine == EngineHashiCorpRaft && record.EngineVersion == EngineVersionV1 {
				if record.Index == 0 || record.Term == 0 || record.Index > out.FSM.Index || record.Term > out.FSM.Term || record.Index > out.RaftBefore.Commit || record.Index > out.RaftBefore.Applied || record.Term > out.RaftBefore.Term {
					return fmt.Errorf("%w: local control marker is ahead of observed FSM/Raft cut", ErrDiverged)
				}
			}
			out.Control = record.snapshot()
		}
	}
	key, headRaw := entries.Cursor().Last()
	if cut.Last == 0 {
		if key != nil || cut.HeadHash != "" {
			return fmt.Errorf("%w: observed empty journal has a head", ErrDiverged)
		}
	} else {
		if !bytes.Equal(key, seqKey(cut.Last)) || headRaw == nil {
			return fmt.Errorf("%w: observed journal head missing or ahead", ErrDiverged)
		}
		if err := charge(key, headRaw); err != nil {
			return err
		}
		var head Entry
		if err := decodeHashiCorpObservedJSON(headRaw, &head); err != nil {
			return fmt.Errorf("%w: observed journal head: %v", ErrDiverged, err)
		}
		if head.Sequence != cut.Last || head.Hash != cut.HeadHash || head.Hash != entryHash(head) || (head.Decision != "commit" && head.Decision != "abort") || head.Epoch == 0 || head.Epoch > cut.Epoch || head.Incarnation == "" || (head.Epoch == cut.Epoch && head.Incarnation != cut.Incarnation) || len(head.Payload) > a.cfg.MaxEntryBytes || (head.Decision == "commit" && cut.DomainApplied[head.Domain] != head.Sequence) {
			return fmt.Errorf("%w: observed journal head contradicts application cut", ErrDiverged)
		}
		out.Head = &head
	}
	for domain, sequence := range cut.DomainApplied {
		if domain == "" || sequence > cut.Applied {
			return fmt.Errorf("%w: invalid observed domain watermark", ErrDiverged)
		}
	}
	return ctx.Err()
}

func hashicorpApplicationCut(s Status) HashiCorpApplicationCut {
	return HashiCorpApplicationCut{Version: s.Version, ClusterID: s.ClusterID, NodeID: s.NodeID, PeerNodeID: s.PeerNodeID, Incarnation: s.Incarnation, Epoch: s.Epoch, Last: s.Last, Committed: s.Committed, Applied: s.Applied, HeadHash: s.HeadHash, DomainApplied: maps.Clone(s.DomainApplied)}
}

func equalHashiCorpApplicationCuts(a, b HashiCorpApplicationCut) bool {
	return a.Version == b.Version && a.ClusterID == b.ClusterID && a.NodeID == b.NodeID && a.PeerNodeID == b.PeerNodeID && a.Incarnation == b.Incarnation && a.Epoch == b.Epoch && a.Last == b.Last && a.Committed == b.Committed && a.Applied == b.Applied && a.HeadHash == b.HeadHash && maps.Equal(a.DomainApplied, b.DomainApplied)
}

func decodeHashiCorpObservedJSON(raw []byte, out any) error {
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return err
	}
	if err := d.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("trailing observed JSON")
	}
	canonical, err := json.Marshal(out)
	if err != nil || !bytes.Equal(raw, canonical) {
		return errors.New("noncanonical observed JSON")
	}
	return nil
}

// The runtime handle is already Authority-owned, but bind its immutable engine
// identity explicitly so this exported observation never attests a foreign
// Node through an accidentally mismatched assembly.
func (a *Authority) validateHashiCorpObservationIdentity(identity hashicorpraft.Identity) error {
	if a.cfg.Hashicorp == nil {
		return ErrNotReady
	}
	digest, err := hashicorpraft.StaticConfigurationSHA256(a.cfg.Hashicorp.Members)
	if err != nil {
		return err
	}
	expected := hashicorpraft.Identity{Engine: hashicorpraft.EngineName, FormatVersion: hashicorpraft.FormatVersion,
		ClusterID: a.cfg.ClusterID, NodeID: a.cfg.NodeID, PeerNodeID: a.cfg.PeerNodeID,
		Incarnation: a.cfg.Incarnation, Epoch: a.cfg.Epoch, GroupID: a.cfg.Hashicorp.GroupID,
		Generation: a.cfg.Hashicorp.Generation, ConfigurationSHA256: digest}
	if identity != expected {
		return fmt.Errorf("%w: observed Node differs from Authority configuration", ErrDiverged)
	}
	return nil
}

func (a *Authority) matchHashiCorpObservedFSM(out *HashiCorpObservation) error {
	for i := range out.Store.Store.Logs {
		log := &out.Store.Store.Logs[i]
		if log.Index != out.FSM.Index {
			continue
		}
		// A restored snapshot watermark hashes the image, not the historical log
		// at the same index. Even a present log cannot prove that image's coverage.
		if out.FSM.Kind == "snapshot" {
			if log.Term != out.FSM.Term {
				return fmt.Errorf("%w: retained log term contradicts snapshot watermark", ErrRaftFSMWatermark)
			}
			return nil
		}
		kind, digest := raftLogIdentity(log)
		if log.Term != out.FSM.Term || kind != out.FSM.Kind || digest != out.FSM.PayloadSHA256 {
			return fmt.Errorf("%w: observed log contradicts persisted FSM watermark", ErrRaftFSMWatermark)
		}
		if kind == "command" {
			if command, recognized, err := decodeMigrationFenceCommand(log.Data); recognized {
				if err != nil {
					return err
				}
				if command.Operation != migrationFenceCommandClear {
					return fmt.Errorf("%w: observed unfenced runtime has an install watermark", ErrDiverged)
				}
				record, err := migrationFenceCommandRecord(command, migrationFenceControlMetadata{Index: log.Index, Term: log.Term, PayloadSHA256: digest}, hashicorpConsensusEngine)
				if err != nil {
					return err
				}
				expected := record.snapshot()
				if !snapshotFenceControlEqual(out.Control, expected) {
					return fmt.Errorf("%w: observed control command differs from durable marker", ErrDiverged)
				}
			} else {
				entry, err := DecodeCommand(log.Data, a.cfg.MaxEntryBytes)
				if err != nil {
					return err
				}
				if err := a.validateRaftEntry(entry); err != nil {
					return err
				}
				if entry.Sequence != out.Application.Applied || entry.Hash != out.Application.HeadHash {
					return fmt.Errorf("%w: observed FSM command contradicts application head", ErrDiverged)
				}
			}
		}
		out.FSMLogMatched = true
		return nil
	}
	// Missing records remain missing. Snapshot validation/coverage belongs to a
	// separate transition protocol and is not inferred from this observation.
	return nil
}
