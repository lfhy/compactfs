package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sync"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

// SnapshotStartupReplayProof is an owned, bounded domain tail from the exact
// durable application cut preserved across startup snapshot replay. Applied
// is that cut's domain watermark, not a Raft index. A participant must rebuild
// the original snapshot plus Entries and compare its complete native contents;
// this value alone does not prove native contents, quorum or serving authority.
type SnapshotStartupReplayProof struct {
	Version int
	Applied uint64
	Entries []Entry
}

type snapshotStartupReplayKey struct{}
type snapshotStartupReplayDomain struct {
	version int
	applied uint64
	bytes   int
	sha     [32]byte
	proof   SnapshotStartupReplayProof
}
type snapshotStartupReplayScope struct {
	mu       sync.RWMutex
	domains  map[string]snapshotStartupReplayDomain
	controls *startupControlReplay
}

type startupReplayCut struct {
	Status
	fence     *MigrationFence
	control   *SnapshotFenceControl
	watermark raftFSMWatermark
}

type startupControlIdentity struct {
	term          uint64
	payloadSHA256 string
}
type startupControlReplay struct {
	frontier raftFSMWatermark
	logs     map[uint64]startupControlIdentity
}

// SnapshotStartupReplay is available only inside Authority's synchronous
// older-snapshot HashiCorp startup Restore callbacks. The private scope binds
// the exact image/version/domain/applied/payload and expires before Restore
// returns. No Authority locks or database reads occur here. Returned entries
// and payloads belong to the caller. Plain/expired contexts have no proof;
// cancellation or image drift returns an error and a zero result.
func SnapshotStartupReplay(ctx context.Context, image SnapshotDomain) (SnapshotStartupReplayProof, bool, error) {
	var zero SnapshotStartupReplayProof
	if ctx == nil {
		return zero, false, fmt.Errorf("%w: nil startup replay context", ErrRaftFSMRestoreOrder)
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	scope, ok := ctx.Value(snapshotStartupReplayKey{}).(*snapshotStartupReplayScope)
	if !ok {
		return zero, false, nil
	}
	scope.mu.RLock()
	defer scope.mu.RUnlock()
	if scope.domains == nil {
		return zero, false, nil
	}
	domain, ok := scope.domains[image.Domain]
	if !ok || domain.version != image.Version || domain.applied != image.Applied || domain.bytes != len(image.Payload) || domain.sha != sha256.Sum256(image.Payload) {
		return zero, true, fmt.Errorf("%w: startup replay image differs", ErrRaftFSMRestoreOrder)
	}
	proof := domain.proof
	proof.Entries = cloneSnapshotEntries(proof.Entries)
	if err := ctx.Err(); err != nil {
		return zero, true, err
	}
	return proof, true, nil
}

func (a *Authority) startupReplayContext(ctx context.Context, image AuthoritySnapshotImage, meta hashicorpraft.SnapshotMeta, previous raftFSMWatermark) (context.Context, func(), error) {
	journal, status, err := a.validatedStartupJournal(ctx, image, previous)
	if err != nil {
		return nil, nil, err
	}
	logs, present, err := hashicorpraft.StartupReplayLogs(ctx, meta.AppliedIndex+1, previous.Index, raftstore.ObservationLimits{Records: raftstore.MaxObservationRecords, Bytes: raftstore.MaxObservationBytes})
	if err != nil {
		return nil, nil, fmt.Errorf("%w: retained startup tail: %w", ErrRaftFSMRestoreOrder, err)
	}
	if !present {
		return nil, nil, fmt.Errorf("%w: no owned startup Raft tail", ErrRaftFSMRestoreOrder)
	}
	if err := a.validateStartupRaftTail(ctx, image, meta, journal, logs, previous); err != nil {
		return nil, nil, err
	}
	controls, err := a.validateStartupControlTail(ctx, image, status, logs, previous)
	if err != nil {
		return nil, nil, err
	}
	bound, revoke := bindSnapshotStartupReplay(ctx, image, journal, status.Status)
	bound.Value(snapshotStartupReplayKey{}).(*snapshotStartupReplayScope).controls = controls
	return bound, revoke, nil
}

func bindSnapshotStartupReplay(ctx context.Context, image AuthoritySnapshotImage, journal []Entry, status Status) (context.Context, func()) {
	scope := &snapshotStartupReplayScope{domains: make(map[string]snapshotStartupReplayDomain, len(image.Domains))}
	for _, domain := range image.Domains {
		proof := SnapshotStartupReplayProof{Version: 1, Applied: status.DomainApplied[domain.Domain]}
		for _, entry := range journal[image.Last:] {
			if entry.Domain == domain.Domain && entry.Decision == "commit" {
				proof.Entries = append(proof.Entries, entry)
			}
		}
		scope.domains[domain.Domain] = snapshotStartupReplayDomain{version: domain.Version, applied: domain.Applied, bytes: len(domain.Payload), sha: sha256.Sum256(domain.Payload), proof: proof}
	}
	return context.WithValue(ctx, snapshotStartupReplayKey{}, scope), func() {
		scope.mu.Lock()
		scope.domains = nil
		scope.mu.Unlock()
	}
}

// This transaction reads and validates the complete original durable cut before
// any participant runs or replaceRaftCut can discard the replay tail. Raw bytes
// are charged before strict decoding/copying. Dynamic consensus status is not
// compared to persisted state. The existing apply/lifetime guards are held.
func (a *Authority) validatedStartupJournal(ctx context.Context, image AuthoritySnapshotImage, previous raftFSMWatermark) ([]Entry, startupReplayCut, error) {
	return a.validatedNativeJournal(ctx, image, &previous, nil)
}

// additionalCharge lets the online verifier share one mandatory raw-byte and
// record budget with its source image. The cold path retains its old bound.
// Callers hold raftApplyMu and lifecycle ownership throughout this read.
func (a *Authority) validatedNativeJournal(ctx context.Context, image AuthoritySnapshotImage, previous *raftFSMWatermark, additionalCharge func([]byte, []byte) error) ([]Entry, startupReplayCut, error) {
	var journal []Entry
	var disk Status
	var cut startupReplayCut
	err := a.db.View(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		state, fsm, entries := tx.Bucket(stateBucket), tx.Bucket(fsmBucket), tx.Bucket(entriesBucket)
		if state == nil || fsm == nil || entries == nil {
			return ErrDiverged
		}
		var used int64
		charge := func(key, raw []byte) error {
			size := int64(len(key)) + int64(len(raw))
			if raw == nil || size > MaxSnapshotBytes-used {
				return fmt.Errorf("%w: startup journal byte limit or missing record", ErrRaftFSMRestoreOrder)
			}
			if additionalCharge != nil {
				if err := additionalCharge(key, raw); err != nil {
					return err
				}
			}
			used += size
			return ctx.Err()
		}
		raw := state.Get(stateKey)
		if err := charge(stateKey, raw); err != nil {
			return err
		}
		if err := decodeHashiCorpObservedJSON(raw, &disk); err != nil {
			return fmt.Errorf("%w: startup state: %v", ErrDiverged, err)
		}
		ram := a.journalStatus()
		a.mu.RLock()
		missingReader := false
		for domain := range a.domains {
			if a.watermarks[domain] == nil {
				missingReader = true
				break
			}
		}
		a.mu.RUnlock()
		if missingReader {
			return fmt.Errorf("%w: startup replay requires every native watermark reader", ErrNotReady)
		}
		if disk.Version != Version || disk.ClusterID != a.cfg.ClusterID || disk.NodeID != a.cfg.NodeID || disk.PeerNodeID != a.cfg.PeerNodeID || disk.Incarnation != a.cfg.Incarnation || disk.Epoch != a.cfg.Epoch || disk.Consensus != string(EngineHashiCorpRaft) || disk.Pending || ram.Pending || disk.FenceID != ram.FenceID || disk.Last != disk.Committed || disk.Committed != disk.Applied || !equalHashiCorpApplicationCuts(hashicorpApplicationCut(disk), hashicorpApplicationCut(ram)) || image.Last > disk.Last {
			return fmt.Errorf("%w: incomplete or different startup application cut", ErrRaftFSMRestoreOrder)
		}
		raw = fsm.Get([]byte(raftFSMWatermarkKey))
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
		if previous != nil && wm != *previous || wm.Sequence != disk.Applied || wm.HeadHash != disk.HeadHash {
			return ErrRaftFSMWatermark
		}
		cut.watermark = wm
		if bucket := tx.Bucket(migrationFenceBucket); bucket != nil {
			if raw := bucket.Get(migrationFenceKey); raw != nil {
				if err := charge(migrationFenceKey, raw); err != nil {
					return err
				}
				var fence MigrationFence
				if err := decodeDurableMigrationFence(raw, &fence); err != nil {
					return err
				}
				cut.fence = &fence
			}
		}
		if bucket := tx.Bucket(migrationControlBucket); bucket != nil {
			if raw := bucket.Get(migrationControlKey); raw != nil {
				if err := charge(migrationControlKey, raw); err != nil {
					return err
				}
				var control migrationFenceControlRecord
				if err := decodeDurableMigrationFenceControl(raw, &control); err != nil {
					return err
				}
				cut.control = control.snapshot()
			}
		}
		ramFence, active := a.migrationFenceSnapshot()
		if active != (cut.fence != nil) || active && ramFence != *cut.fence {
			return fmt.Errorf("%w: startup persisted/RAM migration fence differs", ErrDiverged)
		}
		cursor := entries.Cursor()
		var head string
		for key, raw := cursor.First(); key != nil; key, raw = cursor.Next() {
			if err := charge(key, raw); err != nil {
				return err
			}
			sequence := uint64(len(journal)) + 1
			if len(key) != 8 || binary.BigEndian.Uint64(key) != sequence || sequence > disk.Last {
				return ErrSequence
			}
			var entry Entry
			if err := decodeHashiCorpObservedJSON(raw, &entry); err != nil {
				return fmt.Errorf("%w: startup journal %d: %v", ErrDiverged, sequence, err)
			}
			if entry.Sequence != sequence || entry.Previous != head || entry.Domain == "" || (entry.Decision != "commit" && entry.Decision != "abort") {
				return ErrSequence
			}
			a.mu.RLock()
			registered := a.domains[entry.Domain] != nil
			controlOnly := a.cfg.ControlOnly
			a.mu.RUnlock()
			// A control-only copy keeps the durability and hash chain of
			// native-domain history but cannot semantically replay a domain it
			// deliberately never opens. The entry identity, sequence, hash chain
			// and segment watermarks are still verified below.
			if !registered && !controlOnly {
				return fmt.Errorf("%w: unregistered startup journal domain %q", ErrDiverged, entry.Domain)
			}
			proposed := entry
			proposed.Decision = ""
			if sequence <= image.Last {
				// A conversion image can retain its source incarnation. Its
				// full validated prefix, not the target's new identity rule,
				// is the exact authority for those historical entries.
				if !sameStartupEntry(entry, image.Journal[sequence-1]) || entry.Hash != entryHash(entry) || entry.Epoch == 0 || entry.Epoch > image.SourceEpoch || len(entry.Payload) > a.cfg.MaxEntryBytes {
					return fmt.Errorf("%w: snapshot prefix %d differs", ErrRaftFSMRestoreOrder, sequence)
				}
			} else if err := a.validateRaftEntry(proposed); err != nil {
				return err
			}
			head = entry.Hash
			journal = append(journal, entry)
		}
		if uint64(len(journal)) != disk.Last || head != disk.HeadHash {
			return fmt.Errorf("%w: incomplete startup journal", ErrSequence)
		}
		watermarks, err := snapshotJournalWatermarks(journal)
		if err != nil {
			return err
		}
		for domain, sequence := range watermarks {
			if disk.DomainApplied[domain] != sequence {
				return ErrSequence
			}
		}
		for domain, sequence := range disk.DomainApplied {
			a.mu.RLock()
			registered := a.domains[domain] != nil
			controlOnly := a.cfg.ControlOnly
			a.mu.RUnlock()
			if (!registered && !controlOnly) || watermarks[domain] != sequence {
				return ErrSequence
			}
		}
		if control := cut.control; control != nil && control.Engine == EngineHashiCorpRaft && control.EngineVersion == EngineVersionV1 &&
			(control.Index == 0 || control.Term == 0 || control.Index > wm.Index || control.Term > wm.Term) {
			return fmt.Errorf("%w: startup control exceeds its durable FSM frontier", ErrMigrationMismatch)
		}
		return ctx.Err()
	})
	if err != nil {
		return nil, startupReplayCut{}, err
	}
	cut.Status = disk
	return journal, cut, nil
}

// Rebuild the control side effects of the same already-validated retained logs.
// The final durable control and fence must match before granting any exact old
// control replay. Application entries and snapshot provenance remain unchanged.
func (a *Authority) validateStartupControlTail(ctx context.Context, image AuthoritySnapshotImage, cut startupReplayCut, logs []raft.Log, previous raftFSMWatermark) (*startupControlReplay, error) {
	fence := cloneMigrationFence(image.Fence)
	var last *SnapshotFenceControl
	permit := &startupControlReplay{frontier: previous, logs: make(map[uint64]startupControlIdentity)}
	sequence, head := image.Last, image.HeadHash
	for _, log := range logs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if log.Type != raft.LogCommand {
			continue
		}
		command, recognized, err := decodeMigrationFenceCommand(log.Data)
		if !recognized {
			entry, err := DecodeCommand(log.Data, a.cfg.MaxEntryBytes)
			if err != nil {
				return nil, err
			}
			sequence, head = entry.Sequence, entry.Hash
			continue
		}
		if err != nil {
			return nil, err
		}
		switch command.Operation {
		case migrationFenceCommandInstall:
			f := command.Fence
			member := false
			for _, m := range a.cfg.Hashicorp.Members {
				if m.ID == f.Source.NodeID {
					member = true
					break
				}
			}
			if !member || f.Source.Engine != EngineHashiCorpRaft || f.Source.EngineVersion != EngineVersionV1 || f.Source.ClusterID != a.cfg.ClusterID || f.Source.Incarnation != a.cfg.Incarnation || f.Source.Epoch != a.cfg.Epoch || f.Source.Last != sequence || f.Source.Committed != sequence || f.Source.Applied != sequence || f.Source.HeadHash != head {
				return nil, fmt.Errorf("%w: startup install control contradicts its application cut", ErrMigrationMismatch)
			}
			if err := validateMigrationFenceInstallTransition(fence, command); err != nil {
				return nil, err
			}
			fence = cloneMigrationFence(f)
		case migrationFenceCommandClear:
			if fence != nil && fence.MigrationID != command.MigrationID {
				return nil, ErrMigrationMismatch
			}
			fence = nil
		default:
			return nil, errMigrationFenceCommand
		}
		_, digest := raftLogIdentity(&log)
		record, err := migrationFenceCommandRecord(command, migrationFenceControlMetadata{Index: log.Index, Term: log.Term, PayloadSHA256: digest}, consensusEngine{ID: EngineHashiCorpRaft, Version: EngineVersionV1})
		if err != nil {
			return nil, err
		}
		last = record.snapshot()
		permit.logs[log.Index] = startupControlIdentity{term: log.Term, payloadSHA256: digest}
	}
	if len(permit.logs) == 0 {
		if (fence == nil) != (cut.fence == nil) || fence != nil && *fence != *cut.fence {
			return nil, fmt.Errorf("%w: startup fence changed without a control log", ErrMigrationMismatch)
		}
		if image.FenceControl != nil {
			if !snapshotFenceControlEqual(image.FenceControl, cut.control) {
				return nil, fmt.Errorf("%w: startup snapshot control differs", ErrMigrationMismatch)
			}
		} else if c := cut.control; c != nil && c.Engine == EngineHashiCorpRaft && c.EngineVersion == EngineVersionV1 && len(logs) > 0 && c.Index >= logs[0].Index {
			return nil, fmt.Errorf("%w: startup terminal control has no retained log", ErrMigrationMismatch)
		}
		return nil, nil
	}
	if last == nil || cut.control == nil || !snapshotFenceControlEqual(last, cut.control) || (fence == nil) != (cut.fence == nil) || fence != nil && *fence != *cut.fence {
		return nil, fmt.Errorf("%w: startup control chain differs from durable terminal evidence", ErrMigrationMismatch)
	}
	return permit, ctx.Err()
}

func sameStartupEntry(a, b Entry) bool {
	return a.Sequence == b.Sequence && a.Epoch == b.Epoch && a.Incarnation == b.Incarnation && a.Domain == b.Domain && a.Previous == b.Previous && a.Hash == b.Hash && a.Decision == b.Decision && bytes.Equal(a.Payload, b.Payload)
}

func (a *Authority) validateStartupRaftTail(ctx context.Context, image AuthoritySnapshotImage, meta hashicorpraft.SnapshotMeta, journal []Entry, logs []raft.Log, previous raftFSMWatermark) error {
	next := image.Last + 1
	var last raft.Log
	index, term := meta.AppliedIndex, meta.AppliedTerm
	for _, log := range logs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if log.Index != index+1 || log.Term < term || log.Term > previous.Term {
			return fmt.Errorf("%w: startup Raft index/term", ErrRaftFSMReplay)
		}
		index, term = log.Index, log.Term
		last = log
		switch log.Type {
		case raft.LogCommand:
			if _, recognized, err := decodeMigrationFenceCommand(log.Data); recognized {
				if err != nil {
					return err
				}
				continue
			}
			entry, err := DecodeCommand(log.Data, a.cfg.MaxEntryBytes)
			if err != nil {
				return err
			}
			if err := a.validateRaftEntry(entry); err != nil {
				return err
			}
			if entry.Decision == "" {
				entry.Decision = "commit"
			}
			if entry.Sequence != next || next > uint64(len(journal)) || !sameStartupEntry(entry, journal[next-1]) {
				return fmt.Errorf("%w: Raft startup command differs at %d", ErrRaftFSMReplay, log.Index)
			}
			next++
		case raft.LogConfiguration, raft.LogNoop, raft.LogBarrier:
			// Static configurations were independently validated before NewRaft.
		default:
			return ErrRaftFSMLogType
		}
	}
	kind, digest := raftLogIdentity(&last)
	if next != uint64(len(journal))+1 || last.Index != previous.Index || last.Term != previous.Term || kind != previous.Kind || digest != previous.PayloadSHA256 {
		return fmt.Errorf("%w: retained Raft tail does not reach durable FSM cut", ErrRaftFSMWatermark)
	}
	return ctx.Err()
}
