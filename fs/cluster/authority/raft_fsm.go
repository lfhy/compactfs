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

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	bolt "go.etcd.io/bbolt"
)

const (
	// raftFSMWatermarkFormat identifies the persisted deterministic-apply
	// watermark. It is deliberately distinct from every command and snapshot
	// format so a misread bucket entry always fails closed.
	raftFSMWatermarkFormat  = "compactfs-authority-raft-fsm"
	raftFSMWatermarkVersion = uint32(1)
	raftFSMWatermarkKey     = "watermark"
)

var (
	// ErrRaftFSMReplay marks a raft index that was already applied with a
	// different term, log kind, or payload. Reapplying the identical index is
	// idempotent; any difference is divergence.
	ErrRaftFSMReplay = errors.New("authority raft fsm replay mismatch")
	// ErrRaftFSMLogType marks a raft log type this state machine must never
	// silently accept.
	ErrRaftFSMLogType = errors.New("authority raft fsm unsupported log type")
	// ErrRaftFSMRestoreOrder marks a snapshot older than the applied watermark
	// or one that contradicts the local cut at the same index.
	ErrRaftFSMRestoreOrder = errors.New("authority raft fsm snapshot order violation")
	// ErrRaftFSMWatermark marks a corrupt, unknown, or trailing-data watermark.
	ErrRaftFSMWatermark = errors.New("authority raft fsm watermark")
)

// RaftApplyResult is the deterministic value returned to the proposing client.
// Sequence is the application journal sequence, and never a raft index.
type RaftApplyResult struct {
	Index    uint64
	Term     uint64
	Sequence uint64
	// HeadHash is the application journal hash proven by this apply. Returning
	// it with the FSM result lets the proposer validate the exact committed
	// command without reopening authority.db for a second read transaction.
	HeadHash  string
	Duplicate bool
}

// raftFSMWatermark is the persisted proof of the last raft log this state
// machine accepted. Kind and PayloadSHA256 make an index reuse detectable even
// though the application journal itself only covers command entries.
type raftFSMWatermark struct {
	Format        string `json:"format"`
	Version       uint32 `json:"version"`
	Index         uint64 `json:"index"`
	Term          uint64 `json:"term"`
	Kind          string `json:"kind"`
	PayloadSHA256 string `json:"payload_sha256,omitempty"`
	Sequence      uint64 `json:"sequence"`
	HeadHash      string `json:"head_hash,omitempty"`
}

// RaftFSMHooks binds this Authority to a HashiCorp raft node without starting
// consensus or changing production wiring. Every registered domain must also
// register a snapshot participant before Capture can succeed.
//
// Apply runs serialized beneath raftApplyMu. Capture uses the same lock to take
// one stable cut. Restore holds it while calling participant restore callbacks,
// so a participant must not call back into Authority.
//
// Apply is deterministic: it decodes the canonical engine-neutral command
// envelope, validates identity and hash exactly like the weighted engine, and
// persists the raft watermark in the same bbolt transaction as the applied
// prefix. A duplicate index with identical term/kind/payload is an idempotent
// no-op; any other index reuse fails closed. Raft log indexes may legitimately
// skip values because the engine itself appends noop entries, so the real
// application gap detector is the entry Sequence/Previous hash chain.
func (a *Authority) RaftFSMHooks() (hashicorpraft.Hooks, error) {
	a.mu.RLock()
	closed, started := a.closed, a.raft != nil || a.hashicorp != nil
	a.mu.RUnlock()
	if closed {
		return hashicorpraft.Hooks{}, ErrClosed
	}
	if started {
		return hashicorpraft.Hooks{}, errors.New("authority already runs a consensus runtime")
	}
	return hashicorpraft.Hooks{
		Apply:   a.applyRaftLog,
		Capture: a.captureRaftSnapshot,
		Restore: a.restoreRaftSnapshot,
	}, nil
}

func (a *Authority) applyRaftLog(ctx context.Context, log *raft.Log) (result any) {
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	defer func() {
		if _, failed := result.(error); failed {
			a.startupControlReplay = nil
		}
	}()
	if log == nil {
		return fmt.Errorf("%w: nil raft log", ErrRaftFSMWatermark)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if log.Term == 0 {
		return fmt.Errorf("%w: raft log index %d has term 0", ErrRaftFSMWatermark, log.Index)
	}
	a.mu.RLock()
	closed := a.closed
	a.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	previous, err := a.readRaftWatermark()
	if err != nil {
		return err
	}
	if replay := a.startupControlReplay; replay != nil {
		if previous != replay.frontier {
			return fmt.Errorf("%w: retained startup frontier differs", ErrRaftFSMReplay)
		}
		if log.Index >= replay.frontier.Index {
			defer func() { a.startupControlReplay = nil }()
		}
	}
	kind, payloadSHA := raftLogIdentity(log)
	if log.Index < previous.Index {
		return a.replayOlderRaftLog(log, previous)
	}
	if log.Index == previous.Index {
		if previous.Kind == kind && previous.Term == log.Term && previous.PayloadSHA256 == payloadSHA {
			return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: previous.Sequence, HeadHash: previous.HeadHash, Duplicate: true}
		}
		return fmt.Errorf("%w: index %d already applied as kind=%s term=%d payload=%s",
			ErrRaftFSMReplay, log.Index, previous.Kind, previous.Term, previous.PayloadSHA256)
	}
	switch log.Type {
	case raft.LogCommand:
		if command, recognized, err := decodeMigrationFenceCommand(log.Data); recognized {
			if err != nil {
				return err
			}
			status := a.journalStatusApply()
			watermark := raftFSMWatermark{
				Format: raftFSMWatermarkFormat, Version: raftFSMWatermarkVersion,
				Index: log.Index, Term: log.Term, Kind: kind, PayloadSHA256: payloadSHA,
				Sequence: status.Applied, HeadHash: status.HeadHash,
			}
			if err := a.applyMigrationFenceCommand(ctx, command, migrationFenceControlMetadata{Index: log.Index, Term: log.Term, PayloadSHA256: payloadSHA}, func(tx *bolt.Tx) error {
				return putRaftWatermark(tx, watermark)
			}); err != nil {
				return err
			}
			return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: status.Applied, HeadHash: status.HeadHash}
		}
		if command, recognized, err := decodeDeletionFenceCommand(log.Data); recognized {
			if err != nil {
				return err
			}
			status := a.journalStatusApply()
			watermark := raftFSMWatermark{
				Format: raftFSMWatermarkFormat, Version: raftFSMWatermarkVersion,
				Index: log.Index, Term: log.Term, Kind: kind, PayloadSHA256: payloadSHA,
				Sequence: status.Applied, HeadHash: status.HeadHash,
			}
			if err := a.applyDeletionFenceCommand(ctx, command, deletionFenceControlMetadata{Index: log.Index, Term: log.Term, PayloadSHA256: payloadSHA}, func(tx *bolt.Tx) error {
				return putRaftWatermark(tx, watermark)
			}); err != nil {
				return err
			}
			return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: status.Applied, HeadHash: status.HeadHash}
		}
		if command, recognized, err := decodeServingDrainCommand(log.Data); recognized {
			if err != nil {
				return err
			}
			status := a.journalStatusApply()
			watermark := raftFSMWatermark{
				Format: raftFSMWatermarkFormat, Version: raftFSMWatermarkVersion,
				Index: log.Index, Term: log.Term, Kind: kind, PayloadSHA256: payloadSHA,
				Sequence: status.Applied, HeadHash: status.HeadHash,
			}
			if err := a.applyServingDrainCommand(ctx, command, servingDrainControlMetadata{Index: log.Index, Term: log.Term, PayloadSHA256: payloadSHA}, func(tx *bolt.Tx) error {
				return putRaftWatermark(tx, watermark)
			}); err != nil {
				return err
			}
			return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: status.Applied, HeadHash: status.HeadHash}
		}
		entry, err := DecodeCommand(log.Data, a.cfg.MaxEntryBytes)
		if err != nil {
			return err
		}
		if err := a.validateRaftEntry(entry); err != nil {
			return err
		}
		// An empty decision is the committed form of a proposal, matching the
		// weighted engine. An explicit "commit" is never accepted on the wire.
		decision := entry.Decision
		if decision == "" {
			decision = "commit"
		}
		entry.Decision = ""
		watermark := raftFSMWatermark{
			Format: raftFSMWatermarkFormat, Version: raftFSMWatermarkVersion,
			Index: log.Index, Term: log.Term, Kind: kind, PayloadSHA256: payloadSHA,
			Sequence: entry.Sequence, HeadHash: entry.Hash,
		}
		if err := a.applyRaftEntryTxValidated(ctx, entry, decision, func(tx *bolt.Tx) error {
			return putRaftWatermark(tx, watermark)
		}); err != nil {
			return err
		}
		return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: entry.Sequence, HeadHash: entry.Hash}
	case raft.LogConfiguration:
		// Membership is fixed and validated by the adapter before any log is
		// stored. A configuration entry still advances the engine watermark so
		// a restart cannot re-apply a later command twice.
		status := a.Status()
		watermark := raftFSMWatermark{
			Format: raftFSMWatermarkFormat, Version: raftFSMWatermarkVersion,
			Index: log.Index, Term: log.Term, Kind: kind, PayloadSHA256: payloadSHA,
			Sequence: status.Applied, HeadHash: status.HeadHash,
		}
		if err := a.db.Update(func(tx *bolt.Tx) error { return putRaftWatermark(tx, watermark) }); err != nil {
			return err
		}
		return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: status.Applied, HeadHash: status.HeadHash}
	default:
		return fmt.Errorf("%w: %d", ErrRaftFSMLogType, log.Type)
	}
}

// replayOlderRaftLog handles a log delivered below the persisted watermark.
// The engine keeps no per-index history, but a command can still be proved
// identical through the content-addressed journal entry it carries: the same
// sequence must already be stored with the same hash. Configuration entries
// change no application state, so they are accepted as duplicates. Anything
// else fails closed instead of silently truncating.
func (a *Authority) replayOlderRaftLog(log *raft.Log, watermark raftFSMWatermark) any {
	switch log.Type {
	case raft.LogConfiguration:
		return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: watermark.Sequence, HeadHash: watermark.HeadHash, Duplicate: true}
	case raft.LogCommand:
		if command, recognized, err := decodeMigrationFenceCommand(log.Data); recognized {
			if err != nil {
				return err
			}
			if replay := a.startupControlReplay; replay != nil {
				if identity, ok := replay.logs[log.Index]; ok {
					_, digest := raftLogIdentity(log)
					if identity.term != log.Term || identity.payloadSHA256 != digest {
						return fmt.Errorf("%w: retained startup control identity differs", ErrRaftFSMReplay)
					}
					return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: watermark.Sequence, HeadHash: watermark.HeadHash, Duplicate: true}
				}
			}
			if err := a.replayOlderMigrationFenceCommand(command); err != nil {
				return err
			}
			return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: watermark.Sequence, HeadHash: watermark.HeadHash, Duplicate: true}
		}
		if command, recognized, err := decodeDeletionFenceCommand(log.Data); recognized {
			if err != nil {
				return err
			}
			if err := a.replayOlderDeletionFenceCommand(command); err != nil {
				return err
			}
			return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: watermark.Sequence, HeadHash: watermark.HeadHash, Duplicate: true}
		}
		if command, recognized, err := decodeServingDrainCommand(log.Data); recognized {
			if err != nil {
				return err
			}
			if err := a.replayOlderServingDrainCommand(command); err != nil {
				return err
			}
			return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: watermark.Sequence, HeadHash: watermark.HeadHash, Duplicate: true}
		}
		entry, err := DecodeCommand(log.Data, a.cfg.MaxEntryBytes)
		if err != nil {
			return err
		}
		if err := a.validateRaftEntry(entry); err != nil {
			return err
		}
		stored, err := a.getEntry(entry.Sequence)
		if err != nil {
			return fmt.Errorf("%w: index %d sequence %d is not in the journal: %v",
				ErrRaftFSMReplay, log.Index, entry.Sequence, err)
		}
		if stored.Hash != entry.Hash {
			return fmt.Errorf("%w: index %d sequence %d differs from the stored entry",
				ErrRaftFSMReplay, log.Index, entry.Sequence)
		}
		return RaftApplyResult{Index: log.Index, Term: log.Term, Sequence: entry.Sequence, HeadHash: entry.Hash, Duplicate: true}
	default:
		return fmt.Errorf("%w: %d", ErrRaftFSMLogType, log.Type)
	}
}

// validateRaftEntry mirrors applyWeighted exactly. Any difference between the
// two engines would let an identical journal diverge, so the checks live in one
// place and both callers keep the same error contract.
func (a *Authority) validateRaftEntry(e Entry) error {
	if (e.Decision != "" && e.Decision != "abort") || e.Epoch == 0 || e.Epoch > a.cfg.Epoch ||
		e.Incarnation == "" || (e.Epoch == a.cfg.Epoch && e.Incarnation != a.cfg.Incarnation) ||
		e.Hash != entryHash(e) || len(e.Payload) > a.cfg.MaxEntryBytes {
		return ErrDiverged
	}
	return nil
}

// applyRaftEntryTx records the committed Raft command and decision in one
// Authority transaction, then applies it through the registered domain. The
// consensus log already makes the command durable on a quorum; retaining a
// separate pending write here would only add an fsync. If native Apply fails,
// Committed remains ahead of Applied and replay retries the same idempotent
// command. The watermark hook runs in the same transaction as the
// applied-prefix update.
func (a *Authority) applyRaftEntryTx(ctx context.Context, e Entry, decision string, hook func(*bolt.Tx) error) error {
	return a.applyRaftEntryTxInternal(ctx, e, decision, hook, false)
}

// applyRaftEntryTxValidated is the serialized FSM path after applyRaftLog has
// validated the command identity. The ordinary wrapper remains checked for
// direct callers and tests that provide an untrusted Entry.
func (a *Authority) applyRaftEntryTxValidated(ctx context.Context, e Entry, decision string, hook func(*bolt.Tx) error) error {
	return a.applyRaftEntryTxInternal(ctx, e, decision, hook, true)
}

func (a *Authority) applyRaftEntryTxInternal(ctx context.Context, e Entry, decision string, hook func(*bolt.Tx) error, hashValidated bool) error {
	s := a.journalStatusApply()
	if e.Sequence <= s.Last {
		old, err := a.getEntry(e.Sequence)
		if err != nil {
			return err
		}
		if old.Hash != e.Hash {
			return ErrDiverged
		}
		if old.Decision == decision {
			return a.applyEntryTxWithStatus(ctx, old, hook, s)
		}
	}
	e.Decision = decision
	if handled, err := a.tryApplyWALOnly(ctx, e, hook, s, hashValidated); handled {
		return err
	}
	var committed Status
	var err error
	if hashValidated {
		committed, err = a.storeCommittedEntryWithStatusValidated(e, s)
	} else {
		committed, err = a.storeCommittedEntryWithStatus(e, s)
	}
	if err != nil {
		return err
	}
	return a.applyEntryTxWithStatus(ctx, e, hook, committed)
}

func (a *Authority) captureRaftSnapshot(ctx context.Context) ([]byte, error) {
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	a.mu.RLock()
	closed := a.closed
	a.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	status := a.Status()
	if status.Last != status.Committed || status.Applied != status.Committed || status.Pending {
		return nil, fmt.Errorf("%w: raft snapshot requires a complete applied prefix", ErrNotReady)
	}
	if a.cfg.Hashicorp != nil {
		// During startup native/application state can already be ahead of
		// Raft's snapshot base. Only the callback FSM's completed position,
		// not the upstream dispatch counter, can safely label this payload.
		index, term, present, err := hashicorpraft.CapturedFSMPosition(ctx)
		if err != nil {
			return nil, err
		}
		watermark, err := a.readRaftWatermark()
		if err != nil {
			return nil, err
		}
		if !present || index < watermark.Index || index == watermark.Index && term != watermark.Term {
			return nil, fmt.Errorf("%w: snapshot FSM position is behind the durable application frontier", ErrNotReady)
		}
	}
	sections, err := a.captureAppliedImage(ctx, status)
	if err != nil {
		return nil, err
	}
	// The engine-neutral image deliberately has no raft index or term. The
	// hashicorpraft adapter binds both into its authenticated envelope from
	// raft.SnapshotMeta, so the payload stays reusable by other engines.
	return EncodeAuthoritySnapshotImage(sections.Image)
}

func (a *Authority) restoreRaftSnapshot(ctx context.Context, meta hashicorpraft.SnapshotMeta, payload []byte) (restoreErr error) {
	defer func() {
		if restoreErr != nil {
			a.raftApplyMu.Lock()
			a.startupControlReplay = nil
			a.raftApplyMu.Unlock()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		return err
	}
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		return err
	}
	if image.ClusterID != a.cfg.ClusterID || image.SourceEpoch != a.cfg.Epoch {
		return fmt.Errorf("%w: image cluster=%q epoch=%d does not match cluster=%q epoch=%d",
			ErrRaftFSMRestoreOrder, image.ClusterID, image.SourceEpoch, a.cfg.ClusterID, a.cfg.Epoch)
	}
	if meta.AppliedIndex == 0 || meta.AppliedTerm == 0 {
		return fmt.Errorf("%w: snapshot has no applied index/term", ErrRaftFSMRestoreOrder)
	}
	previous, err := a.readRaftWatermark()
	if err != nil {
		return err
	}
	// During cold startup HashiCorp Raft can restore a snapshot captured before
	// a later migration-fence control command. The image itself is still fully
	// validated above; startupReplayContext below proves that the retained Raft
	// tail advances the image's exact control state to the durable local
	// terminal evidence. A runtime InstallSnapshot and an equal/newer startup
	// snapshot keep the original strict local-fence comparison.
	startupControlReplay := a.hashicorpStartupReplay() && meta.AppliedIndex < previous.Index
	if !startupControlReplay {
		if err := a.validateSnapshotFenceRestore(image.Fence, image.FenceControl, a.Status()); err != nil {
			return err
		}
	}
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	a.startupControlReplay = nil
	a.mu.RLock()
	closed := a.closed
	participants := make(map[string]SnapshotParticipant, len(a.snapshots))
	for domain, participant := range a.snapshots {
		participants[domain] = participant
	}
	registered := make([]string, 0, len(a.domains))
	for domain := range a.domains {
		registered = append(registered, domain)
	}
	a.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	status := a.Status()
	restoreCtx := ctx
	revokeReplay := func() {}
	retainStartupCut := false
	defer func() { revokeReplay() }()
	if !a.hashicorpStartupReplay() && meta.AppliedIndex > previous.Index &&
		status.Last == 0 && status.Committed == 0 && status.Applied == 0 && status.HeadHash == "" {
		// A brand-new voter has an empty Authority and native state. The
		// authoritative InstallSnapshot payload is durable before this callback,
		// but a running native engine cannot be replaced. Only when every
		// participant independently proves an empty, validated native state do
		// we classify the exact cut as requiring a controlled startup install.
		// Any disagreement, invalid payload or partially initialized domain is
		// an ordinary fail-closed error and never a restart request.
		fresh, err := freshRuntimeSnapshotDomains(ctx, image.Domains, participants)
		if err != nil {
			return err
		}
		if fresh {
			sum := sha256.Sum256(payload)
			state := SnapshotRestartState{
				Generation: meta.Generation, LastIncludedIndex: meta.AppliedIndex,
				LastIncludedTerm: meta.AppliedTerm, Commit: image.Committed, Applied: image.Applied,
				PayloadSHA256: hex.EncodeToString(sum[:]), SourceNodeID: image.SourceNodeID,
				DestinationNodeID: a.cfg.NodeID, LocalCommitted: status.Committed,
			}
			a.setSnapshotRestartRequired(state)
			return fmt.Errorf("%w: generation=%d index=%d term=%d source=%s destination=%s native=fresh",
				ErrSnapshotRestartRequired, state.Generation, state.LastIncludedIndex, state.LastIncludedTerm,
				state.SourceNodeID, state.DestinationNodeID)
		}
	}
	if meta.AppliedIndex < previous.Index {
		// On startup HashiCorp Raft restores its latest durable snapshot before
		// replaying the committed tail above it. The Authority watermark may be
		// ahead of that snapshot because the later tail was applied before the
		// previous process exited. Production verifies the complete retained
		// history and native contents, preserving that already-durable cut.
		// Engine-neutral legacy hook owners retain their prefix restore path;
		// runtime InstallSnapshot may never roll an active process backward.
		if !a.hashicorpStartupReplay() {
			return fmt.Errorf("%w: runtime snapshot index %d < applied %d", ErrRaftFSMRestoreOrder, meta.AppliedIndex, previous.Index)
		}
		if a.cfg.Hashicorp != nil {
			boundCtx, revoke, err := a.startupReplayContext(ctx, image, meta, previous)
			if err != nil {
				return err
			}
			restoreCtx, revokeReplay, retainStartupCut = boundCtx, revoke, true
		} else if err := a.validateStartupReplayPrefix(image); err != nil {
			return err
		}
	} else {
		if image.Last < status.Last {
			return fmt.Errorf("%w: snapshot application index %d < local applied %d", ErrRaftFSMRestoreOrder, image.Last, status.Last)
		}
		if image.Last == status.Last && (image.Applied != status.Applied || image.Committed != status.Committed ||
			image.HeadHash != status.HeadHash || !equalDomainWatermarks(image.DomainApplied, status.DomainApplied)) {
			return fmt.Errorf("%w: snapshot application cut differs at index %d", ErrRaftFSMRestoreOrder, image.Last)
		}
		// A full-runtime restart can encounter the same operator-snapshot shape
		// as control-only recovery: HashiCorp's snapshot index includes leader
		// no-op/configuration entries above the last Authority command while the
		// application cut is exactly the durable one. Native reconciliation has
		// already reconstructed every participant at that cut, so restoring the
		// older participant payloads would reject a non-fresh state machine and
		// is unnecessary. Accept only an exact application/control no-op and
		// advance the durable snapshot watermark without rewriting native state.
		if meta.AppliedIndex > previous.Index && image.Last == status.Last {
			if err := a.validateNewerSnapshotWithoutApplicationProgress(image, status); err != nil {
				return err
			}
			return a.persistSnapshotWatermarkOnly(meta, payload, image)
		}
	}
	if meta.AppliedIndex == previous.Index {
		if meta.AppliedTerm != previous.Term || status.Last != image.Last || status.Applied != image.Applied ||
			status.Committed != image.Committed || status.HeadHash != image.HeadHash {
			return fmt.Errorf("%w: equal-index snapshot contradicts the local cut", ErrRaftFSMRestoreOrder)
		}
		if image.Fence != nil {
			if err := a.persistSnapshotFence(image.Fence, image.FenceControl, status); err != nil {
				return fmt.Errorf("restore equal-index migration fence: %w", err)
			}
		}
		if err := a.persistSnapshotDeletionFence(image.DeletionFence); err != nil {
			return fmt.Errorf("restore equal-index deletion fence: %w", err)
		}
		if err := a.persistSnapshotServingDrains(image.ServingDrains); err != nil {
			return fmt.Errorf("restore equal-index serving drains: %w", err)
		}
		return nil
	}
	if a.cfg.ControlOnly {
		// A control-only copy registers no domain participants. The older
		// startup snapshot plus retained tail was already validated above, so
		// keep that durable cut instead of rebuilding native state. A snapshot
		// that is not strictly older than the durable FSM watermark cannot use
		// the retained-tail proof; below, only an exactly equal application cut
		// with identical control records may take the no-rewrite path.
		if !retainStartupCut {
			// HashiCorp snapshots include leader no-op and configuration indexes
			// that never advance the Authority application sequence. A forced
			// operator snapshot can therefore have a Raft index above the last
			// command watermark while carrying exactly the durable application
			// cut. A control-only copy has no native participants to rebuild, so
			// accept that shape only after proving every journal, fence, control
			// and serving-drain record is identical to the durable local state.
			if err := a.validateNewerSnapshotWithoutApplicationProgress(image, status); err != nil {
				return err
			}
			return ctx.Err()
		}
		if err := a.validateWatermarks(ctx); err != nil {
			return err
		}
		if scope, ok := restoreCtx.Value(snapshotStartupReplayKey{}).(*snapshotStartupReplayScope); ok {
			a.startupControlReplay = scope.controls
		}
		return ctx.Err()
	}
	if len(participants) != len(registered) {
		return errors.New("all authority domains require snapshot participants before restore")
	}
	if len(image.Domains) != len(registered) {
		return fmt.Errorf("%w: image has %d domains, %d are registered", ErrRaftFSMRestoreOrder, len(image.Domains), len(registered))
	}
	for _, domain := range image.Domains {
		if _, ok := participants[domain.Domain]; !ok {
			return fmt.Errorf("%w: image domain %q is not registered", ErrRaftFSMRestoreOrder, domain.Domain)
		}
	}
	// Participants validate their native state before any Authority update.
	// The production startup capability requires independent complete-content
	// reconstruction while retaining the current native cut. A failure poisons
	// the adapter FSM and leaves the Authority database untouched.
	for _, domain := range image.Domains {
		if err := ctx.Err(); err != nil {
			return err
		}
		copied := SnapshotDomain{
			Version: domain.Version, Domain: domain.Domain, Applied: domain.Applied,
			Payload: append([]byte(nil), domain.Payload...),
		}
		if err := participants[domain.Domain].Restore(restoreCtx, copied); err != nil {
			return fmt.Errorf("restore authority domain %q: %w", domain.Domain, err)
		}
	}
	if retainStartupCut {
		// All participants proved their complete current contents using the
		// snapshot plus the retained, exact durable tail. Keep that durable
		// Authority cut and FSM watermark as well: a crash before Raft consumes
		// its older tail must not erase the only journal needed to prove the
		// already-ahead native databases on the next cold start. Older Raft
		// callbacks take the existing validated duplicate path.
		if err := a.validateWatermarks(ctx); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if scope, ok := restoreCtx.Value(snapshotStartupReplayKey{}).(*snapshotStartupReplayScope); ok {
			a.startupControlReplay = scope.controls
		}
		if a.snapshotStartupRetainedHook != nil {
			a.snapshotStartupRetainedHook()
		}
		return ctx.Err()
	}
	restored := a.Status()
	restored.Last = image.Last
	restored.Committed = image.Committed
	restored.Applied = image.Applied
	restored.HeadHash = image.HeadHash
	restored.DomainApplied = cloneDomainApplied(image.DomainApplied)
	restored.Pending = false
	restored.Ready = false
	restored.Active = false
	watermark := raftFSMWatermark{
		Format: raftFSMWatermarkFormat, Version: raftFSMWatermarkVersion,
		Index: meta.AppliedIndex, Term: meta.AppliedTerm, Kind: "snapshot",
		Sequence: image.Applied, HeadHash: image.HeadHash,
	}
	payloadSum := sha256.Sum256(payload)
	watermark.PayloadSHA256 = hex.EncodeToString(payloadSum[:])
	// Fence control ownership and the explicit migration target were checked
	// before any native participant was restored.
	if err := a.replaceRaftCut(restored, image.Journal, watermark, image.Fence, image.FenceControl, image.DeletionFence, image.ServingDrains); err != nil {
		return err
	}
	return nil
}

// validateNewerSnapshotWithoutApplicationProgress accepts a startup snapshot
// whose Raft index is ahead of the durable FSM watermark only when it carries
// no application or control progress of its own. A control-only copy has no
// native participants; a full runtime has already reconciled every native
// domain to the same cut. In both cases every durable byte that matters must
// already equal the snapshot, so restoring participant payloads would either
// rewind current state or reject non-fresh state machines without gaining any
// information.
func (a *Authority) validateNewerSnapshotWithoutApplicationProgress(image AuthoritySnapshotImage, status Status) error {
	if image.Last != status.Last || image.Committed != status.Committed || image.Applied != status.Applied ||
		image.HeadHash != status.HeadHash || !equalDomainWatermarks(image.DomainApplied, status.DomainApplied) {
		return fmt.Errorf("%w: control-only newer snapshot application cut differs from durable state", ErrRaftFSMRestoreOrder)
	}
	if err := a.validateStartupReplayPrefix(image); err != nil {
		return err
	}
	localFence, active := a.migrationFenceSnapshot()
	if active != (image.Fence != nil) {
		return fmt.Errorf("%w: control-only newer snapshot migration fence presence differs", ErrRaftFSMRestoreOrder)
	}
	if active {
		if localFence != *image.Fence {
			return fmt.Errorf("%w: control-only newer snapshot migration fence differs", ErrRaftFSMRestoreOrder)
		}
		control, err := a.migrationFenceSnapshotControl(localFence)
		if err != nil {
			return fmt.Errorf("%w: control-only newer snapshot control: %v", ErrRaftFSMRestoreOrder, err)
		}
		if !snapshotFenceControlEqual(control, image.FenceControl) {
			return fmt.Errorf("%w: control-only newer snapshot migration control differs", ErrRaftFSMRestoreOrder)
		}
	} else if image.FenceControl != nil {
		return fmt.Errorf("%w: control-only newer snapshot carries control without a fence", ErrRaftFSMRestoreOrder)
	}
	localDeletion, deletionActive := a.DeletionFenceState()
	if deletionActive != (image.DeletionFence != nil) {
		return fmt.Errorf("%w: control-only newer snapshot deletion fence presence differs", ErrRaftFSMRestoreOrder)
	}
	if deletionActive {
		if !sameDeletionFence(localDeletion, *image.DeletionFence) {
			return fmt.Errorf("%w: control-only newer snapshot deletion fence differs", ErrRaftFSMRestoreOrder)
		}
	}
	drains := a.ServingDrains()
	if len(drains) != len(image.ServingDrains) {
		return fmt.Errorf("%w: control-only newer snapshot serving drains differ", ErrRaftFSMRestoreOrder)
	}
	for node, drain := range drains {
		imageDrain, ok := image.ServingDrains[node]
		if !ok || imageDrain == nil || !sameServingDrain(drain, *imageDrain) {
			return fmt.Errorf("%w: control-only newer snapshot serving drain %q differs", ErrRaftFSMRestoreOrder, node)
		}
	}
	return nil
}

// persistSnapshotWatermarkOnly records that an application-equivalent newer
// snapshot was consumed. No application sequence, native domain, fence or
// status cut changes; only the Raft index/term from which subsequent logs may
// safely continue. This prevents a later restart from treating the same
// already-consumed snapshot as unconsumed history.
func (a *Authority) persistSnapshotWatermarkOnly(meta hashicorpraft.SnapshotMeta, payload []byte, image AuthoritySnapshotImage) error {
	payloadSum := sha256.Sum256(payload)
	watermark := raftFSMWatermark{
		Format: raftFSMWatermarkFormat, Version: raftFSMWatermarkVersion,
		Index: meta.AppliedIndex, Term: meta.AppliedTerm, Kind: "snapshot",
		Sequence: image.Applied, HeadHash: image.HeadHash,
		PayloadSHA256: hex.EncodeToString(payloadSum[:]),
	}
	return a.db.Update(func(tx *bolt.Tx) error { return putRaftWatermark(tx, watermark) })
}

func sameDeletionFence(left, right DeletionFence) bool {
	return left.Format == right.Format && left.Version == right.Version && left.Epoch == right.Epoch &&
		left.ID == right.ID && left.OwnerActivation == right.OwnerActivation && left.MinAge == right.MinAge &&
		left.Started.Equal(right.Started)
}

func sameServingDrain(left, right ServingDrain) bool {
	return left.Format == right.Format && left.Version == right.Version && left.Phase == right.Phase &&
		left.Epoch == right.Epoch && left.ID == right.ID && left.NodeID == right.NodeID &&
		left.Started.Equal(right.Started) && left.Incarnation == right.Incarnation &&
		left.ConsensusEpoch == right.ConsensusEpoch && left.Term == right.Term &&
		left.Activation == right.Activation && left.Applied == right.Applied &&
		left.HeadHash == right.HeadHash && bytes.Equal(left.Evidence, right.Evidence)
}

func (a *Authority) hashicorpStartupReplay() bool {
	a.mu.RLock()
	r := a.hashicorp
	a.mu.RUnlock()
	return r != nil && r.replaying.Load()
}

// freshRuntimeSnapshotDomains returns true only when at least one registered
// participant proves an empty native state and every participant that exposes
// a Fresh callback agrees. A disagreement indicates a partial or ambiguous
// initialization and is returned as an error rather than a restart request.
func freshRuntimeSnapshotDomains(ctx context.Context, domains []SnapshotDomain, participants map[string]SnapshotParticipant) (bool, error) {
	reported := 0
	fresh := 0
	for _, domain := range domains {
		participant, ok := participants[domain.Domain]
		if !ok {
			return false, fmt.Errorf("authority snapshot has unregistered domain %q", domain.Domain)
		}
		if participant.Fresh == nil {
			continue
		}
		copied := SnapshotDomain{Version: domain.Version, Domain: domain.Domain, Applied: domain.Applied,
			Payload: append([]byte(nil), domain.Payload...)}
		ok, err := participant.Fresh(ctx, copied)
		if err != nil {
			return false, fmt.Errorf("inspect fresh authority domain %q: %w", domain.Domain, err)
		}
		reported++
		if ok {
			fresh++
		}
	}
	if reported == 0 {
		return false, nil
	}
	if fresh != reported {
		return false, fmt.Errorf("authority native domains disagree on fresh state: %d of %d participants are empty", fresh, reported)
	}
	return true, nil
}

// validateStartupReplayPrefix proves that the durable journal still contains
// the exact content-addressed prefix carried by the snapshot we are about to
// use as a replay base. Entries above the snapshot are deliberately omitted;
// HashiCorp Raft replays them from its retained log after Restore returns.
func (a *Authority) validateStartupReplayPrefix(image AuthoritySnapshotImage) error {
	status := a.Status()
	// A stale Raft snapshot may be behind the already-applied Authority
	// watermark, but it must never introduce application sequences the local
	// journal has not independently reached. The restored image is replaced
	// first and only the committed Raft tail may move the cut forward again.
	if image.Last > status.Last {
		return fmt.Errorf("%w: snapshot application index %d is ahead of durable journal %d",
			ErrRaftFSMRestoreOrder, image.Last, status.Last)
	}
	for _, entry := range image.Journal {
		stored, err := a.getEntry(entry.Sequence)
		if err != nil {
			return fmt.Errorf("%w: snapshot prefix sequence %d is missing: %v", ErrRaftFSMRestoreOrder, entry.Sequence, err)
		}
		if stored.Hash != entry.Hash || stored.Sequence != entry.Sequence || stored.Decision != entry.Decision {
			return fmt.Errorf("%w: snapshot prefix sequence %d differs from the durable journal", ErrRaftFSMRestoreOrder, entry.Sequence)
		}
	}
	return nil
}

func equalDomainWatermarks(left, right map[string]uint64) bool {
	if len(left) != len(right) {
		return false
	}
	for domain, sequence := range left {
		if right[domain] != sequence {
			return false
		}
	}
	return true
}

func (a *Authority) replaceRaftCut(status Status, journal []Entry, watermark raftFSMWatermark, fence *MigrationFence, control *SnapshotFenceControl, deletionFence *DeletionFence, servingDrains map[string]*ServingDrain) error {
	persisted := a.persistentState(status)
	err := a.db.Update(func(tx *bolt.Tx) error {
		entries := tx.Bucket(entriesBucket)
		cursor := entries.Cursor()
		for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
			if err := cursor.Delete(); err != nil {
				return err
			}
		}
		for _, entry := range journal {
			body, err := json.Marshal(entry)
			if err != nil {
				return err
			}
			if err := entries.Put(seqKey(entry.Sequence), body); err != nil {
				return err
			}
		}
		if err := putState(tx, persisted); err != nil {
			return err
		}
		if err := putSnapshotFenceTx(tx, fence, control); err != nil {
			return err
		}
		if err := putDeletionFenceTx(tx, deletionFence); err != nil {
			return err
		}
		if err := putServingDrainsTx(tx, servingDrains); err != nil {
			return err
		}
		return putRaftWatermark(tx, watermark)
	})
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.state = persisted
	if fence != nil {
		copy := *fence
		a.migrationFence = &copy
	}
	if deletionFence != nil {
		copy := *deletionFence
		a.deletionFence = &copy
	}
	a.servingDrains = cloneServingDrains(servingDrains)
	if fence != nil {
		if h := a.hashicorp; h != nil {
			h.suspended.Store(true)
			h.activeTerm.Store(0)
		}
		if r := a.raft; r != nil {
			r.activeTerm.Store(0)
		}
	}
	a.mu.Unlock()
	return nil
}

func raftLogIdentity(log *raft.Log) (string, string) {
	kind := "other"
	switch log.Type {
	case raft.LogCommand:
		kind = "command"
	case raft.LogConfiguration:
		kind = "configuration"
	}
	sum := sha256.Sum256(log.Data)
	return kind, hex.EncodeToString(sum[:])
}

func (a *Authority) readRaftWatermark() (raftFSMWatermark, error) {
	var watermark raftFSMWatermark
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(fsmBucket)
		if bucket == nil {
			return fmt.Errorf("%w: missing raft fsm bucket", ErrRaftFSMWatermark)
		}
		raw := bucket.Get([]byte(raftFSMWatermarkKey))
		if raw == nil {
			return nil
		}
		decoded, err := decodeRaftWatermark(raw)
		if err != nil {
			return err
		}
		watermark = decoded
		return nil
	})
	return watermark, err
}

func decodeRaftWatermark(raw []byte) (raftFSMWatermark, error) {
	var watermark raftFSMWatermark
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&watermark); err != nil {
		return raftFSMWatermark{}, fmt.Errorf("%w: decode: %v", ErrRaftFSMWatermark, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return raftFSMWatermark{}, fmt.Errorf("%w: trailing data: %v", ErrRaftFSMWatermark, err)
	}
	if watermark.Format != raftFSMWatermarkFormat || watermark.Version != raftFSMWatermarkVersion ||
		watermark.Index == 0 || watermark.Term == 0 || watermark.Kind == "" {
		return raftFSMWatermark{}, fmt.Errorf("%w: identity index=%d term=%d kind=%q",
			ErrRaftFSMWatermark, watermark.Index, watermark.Term, watermark.Kind)
	}
	return watermark, nil
}

func putRaftWatermark(tx *bolt.Tx, watermark raftFSMWatermark) error {
	bucket := tx.Bucket(fsmBucket)
	if bucket == nil {
		return fmt.Errorf("%w: missing raft fsm bucket", ErrRaftFSMWatermark)
	}
	raw, err := json.Marshal(watermark)
	if err != nil {
		return err
	}
	return bucket.Put([]byte(raftFSMWatermarkKey), raw)
}
