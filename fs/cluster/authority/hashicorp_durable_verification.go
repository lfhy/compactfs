package authority

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// HashiCorpSnapshotVerification describes a fully reconstructed persisted
// snapshot, including all native domains. It contains digests, never the
// snapshot's potentially secret native payloads.
type HashiCorpSnapshotVerification struct {
	ID           string                     `json:"id"`
	Index        uint64                     `json:"index"`
	Term         uint64                     `json:"term"`
	Last         uint64                     `json:"last"`
	ImageSHA256  string                     `json:"image_sha256"`
	RecoveryBase bool                       `json:"recovery_base"`
	Domains      []NativeDomainVerification `json:"domains"`
}

// HashiCorpDurableStateVerification joins the original source/native proof
// with an owned persisted Raft store and every published snapshot, in the same
// Apply window after one real ReadBarrier. The store and snapshot inventory
// are not a cross-file atomic snapshot. Coverage requires an unchanged, fully
// committed/applied Raft frontier; concurrent proposals, barriers, retention or
// compaction may make this bounded operation fail and need a fresh retry.
//
// This is a local recovery-chain verification, not a member proof set, product
// initialization proof, signature, release intent or serving authorization.
type HashiCorpDurableStateVerification struct {
	Version       uint32                           `json:"version"`
	Native        HashiCorpNativeStateVerification `json:"native"`
	StoreSHA256   string                           `json:"store_sha256"`
	DurableSHA256 string                           `json:"durable_sha256"`
	Control       *SnapshotFenceControl            `json:"control,omitempty"`
	// ControlLogMatched is false when a compacted clear record is only
	// canonical live metadata plus checkpoint fence=nil equivalence. The
	// current image format does not preserve cleared control metadata.
	ControlLogMatched bool                            `json:"control_log_matched"`
	Snapshots         []HashiCorpSnapshotVerification `json:"snapshots"`
	BaseID            string                          `json:"base_id,omitempty"`
	CoveredThrough    uint64                          `json:"covered_through"`
	Records           uint64                          `json:"records"`
	Bytes             uint64                          `json:"bytes"`
	SHA256            string                          `json:"sha256,omitempty"`
}

type nativeDurableVerification struct {
	out            HashiCorpDurableStateVerification
	initialization *productInitializationVerification
	member         *memberStateVerification
	seedHistory    *seedHistoryVerification
	seedTree       *seedTreeVerification
}

// VerifyHashiCorpDurableState additionally verifies the actual retained Raft
// recovery chains. All raw source/journal/store/snapshot bytes and inventory
// names share the mandatory limits; native callbacks retain their own scratch
// bounds. Every published snapshot is decoded and independently reconstructed
// to the current native contents. Missing/corrupt/oversize/foreign state fails
// closed, without Restore or repair; all errors return a wholly zero result.
// The existing VerifyHashiCorpNativeState v1 contract remains unchanged.
func (a *Authority) VerifyHashiCorpDurableState(ctx context.Context, sourceImage []byte, limits raftstore.ObservationLimits) (HashiCorpDurableStateVerification, error) {
	var zero HashiCorpDurableStateVerification
	durable := &nativeDurableVerification{}
	native, err := a.verifyHashiCorpNativeState(ctx, sourceImage, limits, durable)
	if err != nil {
		return zero, err
	}
	return durable.result(ctx, native)
}

func (durable *nativeDurableVerification) result(ctx context.Context, native HashiCorpNativeStateVerification) (HashiCorpDurableStateVerification, error) {
	var zero HashiCorpDurableStateVerification
	out := durable.out
	out.Version, out.Native = 1, native
	out.Records += native.Records
	out.Bytes += native.Bytes
	raw, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	out.SHA256 = nativeVerificationSHA(raw)
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return out, nil
}

func sameDurableRaftFrontier(before, after hashicorpraft.Status) bool {
	return before.Term == after.Term && before.Last == before.Commit && before.Commit == before.Applied &&
		before.Last == after.Last && before.Commit == after.Commit && before.Applied == after.Applied
}

func (v *nativeDurableVerification) capture(ctx context.Context, a *Authority, node *hashicorpraft.Node, native HashiCorpNativeStateVerification, journal []Entry, cut startupReplayCut, participants map[string]SnapshotParticipant, readers map[string]func(context.Context) (uint64, error), limits raftstore.ObservationLimits) error {
	if !sameDurableRaftFrontier(native.RaftBefore, native.RaftBefore) {
		return fmt.Errorf("%w: durable verification requires a complete Raft frontier (last=%d commit=%d applied=%d)", ErrNotReady, native.RaftBefore.Last, native.RaftBefore.Commit, native.RaftBefore.Applied)
	}
	if native.Records >= limits.Records || native.Bytes >= limits.Bytes {
		return raftstore.ErrObservationLimit
	}
	remaining := raftstore.ObservationLimits{Records: limits.Records - native.Records, Bytes: limits.Bytes - native.Bytes}
	var observed hashicorpraft.DurableStateObservation
	var trees []hashicorpraft.DurableSnapshotTree
	var err error
	if v.seedTree != nil {
		observed, trees, err = node.ObserveDurableStateWithSnapshotTrees(ctx, remaining)
	} else {
		observed, err = node.ObserveDurableState(ctx, remaining)
	}
	if err != nil {
		return err
	}
	// Local-only member capture has no leader barrier. Replication can append
	// after the native window was sampled, including while Verify callbacks
	// run. Reject that changed window before interpreting newly observed logs
	// against its older application/FSM cut as if they were corruption.
	if v.member != nil && !sameMemberRaftWindow(native.RaftBefore, node.Status()) {
		return fmt.Errorf("%w: member Raft frontier changed before durable verification", ErrNotReady)
	}
	if observed.Identity != native.Identity {
		return ErrEngineIdentity
	}
	v.out.Records, v.out.Bytes = observed.Records, observed.Bytes
	v.out.StoreSHA256, v.out.DurableSHA256 = observed.Store.SHA256, observed.SHA256
	v.out.CoveredThrough = native.RaftBefore.Applied
	logs := observed.Store.Store.Logs
	if err := verifyDurableStableTerms(observed.Store.Store.Uint64, native.RaftBefore.Term); err != nil {
		return err
	}
	anchors := []durableRaftAnchor{{cut.watermark.Index, cut.watermark.Term}}
	if v.member == nil {
		// Only a fresh leader barrier establishes currentTerm at the endpoint.
		anchors = append(anchors, durableRaftAnchor{native.RaftBefore.Applied, native.RaftBefore.Term})
	} else {
		endpoint, err := memberDurableEndpointAnchor(observed, native.RaftBefore)
		if err != nil {
			return err
		}
		anchors = append(anchors, endpoint)
	}
	for _, log := range logs {
		anchors = append(anchors, durableRaftAnchor{log.Index, log.Term})
	}
	for _, snapshot := range observed.Snapshots {
		anchors = append(anchors, durableRaftAnchor{snapshot.Meta.Index, snapshot.Meta.Term})
	}
	if c := cut.control; c != nil && c.Engine == EngineHashiCorpRaft {
		anchors = append(anchors, durableRaftAnchor{c.Index, c.Term})
	}
	if err := verifyDurableRaftAnchors(anchors); err != nil {
		return err
	}
	if err := a.verifyDurableRetainedLogs(ctx, logs, journal, cut, native.RaftBefore); err != nil {
		return err
	}
	v.out.Control = cloneSnapshotFenceControl(cut.control)
	if cut.fence != nil {
		return ErrMigrationFenced
	}
	if c := cut.control; c != nil {
		if c.Engine != EngineHashiCorpRaft || c.EngineVersion != EngineVersionV1 || c.Operation != migrationFenceCommandClear {
			return fmt.Errorf("%w: unfenced HashiCorp frontier has an incompatible terminal control", ErrMigrationMismatch)
		}
		raw, err := encodeMigrationFenceCommand(migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion, Operation: migrationFenceCommandClear, MigrationID: c.MigrationID})
		if err != nil || nativeVerificationSHA(raw) != c.PayloadSHA256 {
			return ErrMigrationMismatch
		}
		if log := durableLogAt(logs, c.Index); log != nil {
			if log.Type != raft.LogCommand || log.Term != c.Term || nativeVerificationSHA(log.Data) != c.PayloadSHA256 {
				return ErrMigrationMismatch
			}
			v.out.ControlLogMatched = true
		}
	}
	var baseTerm, baseIndex uint64
	var baseImage AuthoritySnapshotImage
	baseProof := -1
	wmSnapshotMatched := cut.watermark.Kind != "snapshot"
	wmConfigurationMatched := cut.watermark.Kind != "configuration"
	if log := durableLogAt(logs, cut.watermark.Index); log != nil && cut.watermark.Kind == "configuration" {
		wmConfigurationMatched = true // exact bytes were checked above
	}
	for _, snapshot := range observed.Snapshots {
		if snapshot.Meta.Index > native.RaftBefore.Applied || snapshot.Meta.Term > native.RaftBefore.Term {
			return fmt.Errorf("%w: snapshot exceeds verified Raft frontier", ErrNotReady)
		}
		if log := durableLogAt(logs, snapshot.Meta.Index); log != nil && log.Term != snapshot.Meta.Term {
			return fmt.Errorf("%w: snapshot contradicts retained log term", ErrRaftFSMWatermark)
		}
		image, err := DecodeAuthoritySnapshotImage(snapshot.Payload)
		if err != nil {
			return err
		}
		if err := ValidateAuthoritySnapshotImage(image); err != nil {
			return err
		}
		if image.ClusterID != a.cfg.ClusterID || image.SourceEpoch != a.cfg.Epoch || image.Last > uint64(len(journal)) || len(image.Domains) != len(participants) {
			return fmt.Errorf("%w: persisted snapshot application identity/cut differs", ErrDiverged)
		}
		for i := range image.Journal {
			if !sameStartupEntry(image.Journal[i], journal[i]) {
				return fmt.Errorf("%w: persisted snapshot journal prefix differs", ErrDiverged)
			}
		}
		if snapshot.Meta.Index >= cut.watermark.Index && (image.Last != cut.Last || image.HeadHash != cut.HeadHash || !equalDomainWatermarks(image.DomainApplied, cut.DomainApplied)) {
			return fmt.Errorf("%w: snapshot covers FSM index but omits application history", ErrRaftFSMWatermark)
		}
		if c := image.FenceControl; c != nil && c.Engine == EngineHashiCorpRaft {
			if c.Index > snapshot.Meta.Index || c.Term > snapshot.Meta.Term {
				return ErrMigrationMismatch
			}
			anchors = append(anchors, durableRaftAnchor{c.Index, c.Term})
			if log := durableLogAt(logs, c.Index); log != nil {
				kind, digest := raftLogIdentity(log)
				if kind != "command" || log.Term != c.Term || digest != c.PayloadSHA256 {
					return fmt.Errorf("%w: snapshot control contradicts retained log", ErrMigrationMismatch)
				}
			}
		}
		proof := HashiCorpSnapshotVerification{ID: snapshot.ID, Index: snapshot.Meta.Index, Term: snapshot.Meta.Term, Last: image.Last, ImageSHA256: snapshot.PayloadSHA256}
		proof.Domains, err = v.verifySnapshotDomains(ctx, image, snapshot.PayloadSHA256, journal, cut, participants, readers, remaining)
		if err != nil {
			return err
		}
		v.out.Snapshots = append(v.out.Snapshots, proof)
		if snapshot.Meta.Term > baseTerm || snapshot.Meta.Term == baseTerm && snapshot.Meta.Index > baseIndex {
			v.out.BaseID, baseTerm, baseIndex = snapshot.ID, snapshot.Meta.Term, snapshot.Meta.Index
			baseImage, baseProof = image, len(v.out.Snapshots)-1
		}
		if cut.watermark.Kind == "snapshot" && snapshot.Meta.Index == cut.watermark.Index && snapshot.Meta.Term == cut.watermark.Term && snapshot.PayloadSHA256 == cut.watermark.PayloadSHA256 {
			wmSnapshotMatched = true
		}
		if cut.watermark.Kind == "configuration" && snapshot.Meta.ConfigurationIndex == cut.watermark.Index && nativeVerificationSHA(raft.EncodeConfiguration(snapshot.Meta.Configuration)) == cut.watermark.PayloadSHA256 {
			wmConfigurationMatched = true
		}
	}
	if err := verifyDurableRaftAnchors(anchors); err != nil {
		return err
	}
	if !wmSnapshotMatched {
		return fmt.Errorf("%w: durable FSM snapshot payload is no longer available", ErrRaftFSMWatermark)
	}
	if !wmConfigurationMatched {
		return fmt.Errorf("%w: durable FSM configuration has no matching log/checkpoint", ErrRaftFSMWatermark)
	}
	// Upstream restores the first snapshot in descending term/index order.
	// Older retained snapshots need not retain a complete Raft suffix after
	// compaction; their native reconstruction above does not assert otherwise.
	if baseProof >= 0 {
		v.out.Snapshots[baseProof].RecoveryBase = true
	}
	tail, err := a.verifyDurableRecoveryTail(ctx, baseImage, baseIndex, baseTerm, logs, journal, cut, native.RaftBefore)
	if err != nil {
		return err
	}
	if _, err := a.validateStartupControlTail(ctx, baseImage, cut, tail, cut.watermark); err != nil {
		return err
	}
	if v.seedHistory != nil {
		if err := v.seedHistory.capture(ctx, a, observed, native, journal, cut); err != nil {
			return err
		}
	}
	if v.seedTree != nil {
		if v.seedHistory == nil {
			return ErrSeedHistoryUnavailable
		}
		found := false
		for _, tree := range trees {
			if tree.ID != v.seedHistory.out.SeedID {
				continue
			}
			if found || tree.Version != 1 || tree.Files != 2 || tree.Bytes == 0 || tree.Bytes > raftstore.MaxObservationBytes || !isLowerHex(tree.SHA256, 64) {
				return ErrDiverged
			}
			v.seedTree.out, found = tree, true
		}
		if !found {
			return ErrSeedHistoryUnavailable
		}
	}
	return ctx.Err()
}

type durableRaftAnchor struct{ index, term uint64 }

// Snapshot, completed FSM and retained control anchors belong to one Raft
// history even when compaction removed their individual log records.
func verifyDurableRaftAnchors(anchors []durableRaftAnchor) error {
	sort.Slice(anchors, func(i, j int) bool { return anchors[i].index < anchors[j].index })
	for i, anchor := range anchors {
		if anchor.index == 0 || anchor.term == 0 || i > 0 && (anchors[i-1].term > anchor.term || anchors[i-1].index == anchor.index && anchors[i-1].term != anchor.term) {
			return fmt.Errorf("%w: persisted recovery anchors contradict Raft index/term ordering", ErrRaftFSMWatermark)
		}
	}
	return nil
}

func verifyDurableStableTerms(records []raftstore.Uint64Record, term uint64) error {
	found := false
	for _, record := range records {
		switch string(record.Key) {
		case "CurrentTerm":
			if record.Value != term {
				return fmt.Errorf("%w: persisted current term differs from runtime", ErrRaftFSMWatermark)
			}
			found = true
		case "LastVoteTerm":
			if record.Value > term {
				return fmt.Errorf("%w: persisted vote term exceeds current term", ErrRaftFSMWatermark)
			}
		}
	}
	if !found || term == 0 {
		return fmt.Errorf("%w: persisted current term is missing", ErrRaftFSMWatermark)
	}
	return nil
}

func durableLogAt(logs []raft.Log, index uint64) *raft.Log {
	i := sort.Search(len(logs), func(i int) bool { return logs[i].Index >= index })
	if i < len(logs) && logs[i].Index == index {
		return &logs[i]
	}
	return nil
}

func (a *Authority) verifyDurableRetainedLogs(ctx context.Context, logs []raft.Log, journal []Entry, cut startupReplayCut, status hashicorpraft.Status) error {
	var index, term uint64
	for _, log := range logs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if log.Index <= index || log.Index > status.Applied || log.Term < term || log.Term > status.Term {
			return ErrRaftFSMReplay
		}
		index, term = log.Index, log.Term
		switch log.Type {
		case raft.LogCommand:
			if command, recognized, err := decodeMigrationFenceCommand(log.Data); recognized {
				if err != nil {
					return err
				}
				if command.Operation == migrationFenceCommandInstall {
					if err := a.verifyDurableInstallCut(command.Fence, journal); err != nil {
						return err
					}
				}
			} else if _, err := a.durableJournalLog(log, journal); err != nil {
				return err
			}
		case raft.LogConfiguration:
			// Node validates every actual configuration against static identity.
		case raft.LogNoop, raft.LogBarrier:
			if len(log.Data) != 0 {
				return ErrRaftFSMLogType
			}
		default:
			return ErrRaftFSMLogType
		}
		if (log.Type == raft.LogCommand || log.Type == raft.LogConfiguration) && log.Index > cut.watermark.Index {
			return fmt.Errorf("%w: persisted callback log exceeds completed FSM", ErrNotReady)
		}
		if log.Index == cut.watermark.Index && cut.watermark.Kind != "snapshot" {
			kind, digest := raftLogIdentity(&log)
			if log.Term != cut.watermark.Term || kind != cut.watermark.Kind || digest != cut.watermark.PayloadSHA256 {
				return ErrRaftFSMWatermark
			}
		}
	}
	return nil
}

func (a *Authority) durableJournalLog(log raft.Log, journal []Entry) (Entry, error) {
	entry, err := DecodeCommand(log.Data, a.cfg.MaxEntryBytes)
	if err != nil {
		return Entry{}, err
	}
	if entry.Decision != "" && entry.Decision != "abort" {
		return Entry{}, fmt.Errorf("%w: invalid retained wire decision", ErrRaftFSMReplay)
	}
	if entry.Decision == "" {
		entry.Decision = "commit"
	}
	if entry.Sequence == 0 || entry.Sequence > uint64(len(journal)) || !sameStartupEntry(entry, journal[entry.Sequence-1]) {
		return Entry{}, fmt.Errorf("%w: retained command contradicts complete application journal", ErrRaftFSMReplay)
	}
	return entry, nil
}

func (a *Authority) verifyDurableInstallCut(f *MigrationFence, journal []Entry) error {
	if f == nil || f.Source.Engine != EngineHashiCorpRaft || f.Source.EngineVersion != EngineVersionV1 || f.Source.ClusterID != a.cfg.ClusterID || f.Source.Incarnation != a.cfg.Incarnation || f.Source.Epoch != a.cfg.Epoch || f.Source.Last > uint64(len(journal)) {
		return ErrMigrationMismatch
	}
	member := false
	for _, m := range a.cfg.Hashicorp.Members {
		member = member || m.ID == f.Source.NodeID
	}
	head := ""
	if f.Source.Last != 0 {
		head = journal[f.Source.Last-1].Hash
	}
	if !member || f.Source.Last != f.Source.Committed || f.Source.Last != f.Source.Applied || f.Source.HeadHash != head {
		return ErrMigrationMismatch
	}
	return nil
}

func (a *Authority) verifyDurableRecoveryTail(ctx context.Context, image AuthoritySnapshotImage, base, baseTerm uint64, logs []raft.Log, journal []Entry, cut startupReplayCut, status hashicorpraft.Status) ([]raft.Log, error) {
	start := sort.Search(len(logs), func(i int) bool { return logs[i].Index > base })
	tail := logs[start:]
	index, term, sequence := base, baseTerm, image.Last
	for _, log := range tail {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if log.Index != index+1 || log.Term < term {
			return nil, fmt.Errorf("%w: uncovered persisted Raft index/term", ErrRaftFSMReplay)
		}
		index, term = log.Index, log.Term
		if log.Type != raft.LogCommand {
			continue
		}
		if _, recognized, _ := decodeMigrationFenceCommand(log.Data); recognized {
			continue
		}
		entry, err := a.durableJournalLog(log, journal)
		if err != nil {
			return nil, err
		}
		if entry.Sequence != sequence && entry.Sequence != sequence+1 {
			return nil, ErrSequence
		}
		sequence = entry.Sequence
	}
	if index != status.Applied || sequence != cut.Last || cut.watermark.Index > base && durableLogAt(tail, cut.watermark.Index) == nil {
		return nil, fmt.Errorf("%w: recovery chain does not reach complete current cut", ErrRaftFSMReplay)
	}
	return tail, nil
}

func (v *nativeDurableVerification) verifySnapshotDomains(ctx context.Context, image AuthoritySnapshotImage, imageSHA string, journal []Entry, cut startupReplayCut, participants map[string]SnapshotParticipant, readers map[string]func(context.Context) (uint64, error), limits raftstore.ObservationLimits) ([]NativeDomainVerification, error) {
	var proofs []NativeDomainVerification
	for _, section := range image.Domains {
		participant, ok := participants[section.Domain]
		if !ok || participant.Verify == nil || readers[section.Domain] == nil {
			return nil, ErrNotReady
		}
		if v.out.Records >= limits.Records || uint64(len(section.Domain))+8 > limits.Bytes-v.out.Bytes {
			return nil, raftstore.ErrObservationLimit
		}
		v.out.Records++
		v.out.Bytes += uint64(len(section.Domain)) + 8
		applied := cut.DomainApplied[section.Domain]
		if current, err := readers[section.Domain](ctx); err != nil || current != applied {
			if err != nil {
				return nil, err
			}
			return nil, ErrDiverged
		}
		tail := NativeSnapshotReplay{Version: 1, SourceLast: image.Last, Applied: applied}
		for _, entry := range journal[image.Last:] {
			if entry.Decision == "commit" && entry.Domain == section.Domain {
				tail.Entries = append(tail.Entries, entry)
			}
		}
		raw, err := json.Marshal(struct {
			ImageSHA256 string
			Domain      string
			Replay      NativeSnapshotReplay
		}{imageSHA, section.Domain, tail})
		if err != nil {
			return nil, err
		}
		proof := NativeDomainVerification{Domain: section.Domain, SourceApplied: section.Applied, Applied: applied, Entries: uint64(len(tail.Entries)), SourcePayloadSHA256: nativeVerificationSHA(section.Payload), TailSHA256: nativeVerificationSHA(raw)}
		copied := section
		copied.Payload, tail.Entries = append([]byte(nil), section.Payload...), cloneSnapshotEntries(tail.Entries)
		if err := participant.Verify(ctx, copied, tail); err != nil {
			return nil, fmt.Errorf("verify persisted snapshot domain %q: %w", section.Domain, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if current, err := readers[section.Domain](ctx); err != nil || current != applied {
			if err != nil {
				return nil, err
			}
			return nil, ErrDiverged
		}
		proofs = append(proofs, proof)
	}
	return proofs, ctx.Err()
}
