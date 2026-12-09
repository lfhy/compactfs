package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/lfhy/compactfs/utils/raft"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const (
	// SnapshotDomainVersion versions the participant-facing cut/image envelope.
	SnapshotDomainVersion       = 1
	localSnapshotVersion        = 2
	localSnapshotJournalVersion = 2
	localSnapshotFenceVersion   = 3
	// localSnapshotEvidenceVersion adds the canonical owner evidence that was
	// captured atomically with the migration fence hold. Version 3 remains valid
	// and unchanged for fences without owner evidence.
	localSnapshotEvidenceVersion = 4
	// localSnapshotDeletionFenceVersion adds the replicated deletion-fence
	// record. Versions 2-4 remain readable and must not carry it.
	localSnapshotDeletionFenceVersion = 5
	// localSnapshotServingDrainVersion adds the active per-member serving
	// drains. Versions 2-5 remain readable and must not carry them.
	localSnapshotServingDrainVersion = 6
	localSnapshotLegacyVersion       = 1
	localSnapshotHeaderMax           = 64 << 10
	localSnapshotMagic               = "CPFSAUS1"
	localSnapshotMaxDomains          = 64
	localSnapshotEntryFrameMax       = 4
	localSnapshotMaxEntryBytes       = 64 << 20
	localSnapshotFormat              = "compactfs-authority-local-snapshot"
)

// SnapshotDomain is one domain's opaque native state at an Authority applied
// prefix. Capture receives Payload nil. Restore receives a defensive copy.
type SnapshotDomain struct {
	Version int    `json:"version"`
	Domain  string `json:"domain"`
	Applied uint64 `json:"applied"`
	Payload []byte `json:"payload,omitempty"`
}

// LocalSnapshotInfo is the validated, caller-owned description of one
// CPFSAUS1 applied prefix. Domains are sorted by name and include defensive
// payload copies. It intentionally omits the Raft payload envelope bytes.
type LocalSnapshotInfo struct {
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Commit            uint64
	Applied           uint64
	Authority         Status
	Journal           []Entry
	Domains           []SnapshotDomain
	Fence             *MigrationFence
}

// SnapshotParticipant couples one registered event domain to its native state
// capture, startup restore and optional online verification. Capture and Restore
// retain their original snapshot-owner contexts. Online Verify runs with the
// Authority admission gate and Raft Apply lock held. None may reenter Authority.
// Capture runs with Raft Apply serialized; it must read one stable native state
// whose marker equals cut.Applied. Restore is called before retained Raft tail
// replay and must fail closed rather than install into an active target.
type SnapshotParticipant struct {
	Capture func(context.Context, SnapshotDomain) ([]byte, error)
	Restore func(context.Context, SnapshotDomain) error
	// Fresh reports whether this participant holds an empty, installable native
	// state that has never applied any command. It is consulted only for a
	// runtime InstallSnapshot whose durable authority cut is still empty. A true
	// result permits a controlled restart so the startup path can install the
	// validated native base; it never permits an in-process replace. A false
	// result keeps the ordinary exact-state restore requirements. Errors are
	// fail-closed and never classified as a restart.
	Fresh func(context.Context, SnapshotDomain) (bool, error)
	// Verify reconstructs an original image plus an exact committed domain
	// tail and compares complete current native contents without changing the
	// active owner. It must not call back into Authority. Its explicit owned
	// inputs confer no startup, migration or serving authority.
	Verify func(context.Context, SnapshotDomain, NativeSnapshotReplay) error
	// ClassifyInitialization classifies application effects of the explicit
	// source and committed tail. It is optional for all existing paths and
	// mandatory only for product initialization-effects capture. Inputs are
	// independently owned; it must not reenter Authority or mutate active state.
	// Classification grants no serving, transition or startup permission.
	ClassifyInitialization func(context.Context, SnapshotDomain, NativeSnapshotReplay) (NativeInitializationEffects, error)
}

// NativeSnapshotReplay is an explicit local verification input, not a startup
// capability or an authorization. SourceLast is the entire original neutral
// image's global Last; Applied is the current domain watermark. Entries contains
// only this domain's committed records strictly above SourceLast, in order.
// An empty tail requires Applied == image.Applied, which may be < SourceLast.
// Every Verify callback receives independent copies of entries and payloads.
type NativeSnapshotReplay struct {
	Version    int
	SourceLast uint64
	Applied    uint64
	Entries    []Entry
}

type localSnapshotDomainHeader struct {
	Domain   string `json:"domain"`
	Applied  uint64 `json:"applied"`
	Length   int64  `json:"length"`
	Checksum string `json:"checksum"`
}

type localSnapshotHeader struct {
	Format            string                      `json:"format"`
	Version           int                         `json:"version"`
	ClusterID         string                      `json:"cluster_id"`
	NodeID            string                      `json:"node_id"`
	PeerNodeID        string                      `json:"peer_node_id"`
	Incarnation       string                      `json:"incarnation"`
	Epoch             uint64                      `json:"epoch"`
	Consensus         string                      `json:"consensus"`
	RaftGeneration    uint64                      `json:"raft_generation"`
	LastIncludedIndex uint64                      `json:"last_included_index"`
	LastIncludedTerm  uint64                      `json:"last_included_term"`
	RaftCommit        uint64                      `json:"raft_commit"`
	RaftApplied       uint64                      `json:"raft_applied"`
	Authority         Status                      `json:"authority"`
	JournalEntries    int64                       `json:"journal_entries,omitempty"`
	JournalBytes      int64                       `json:"journal_bytes,omitempty"`
	JournalChecksum   string                      `json:"journal_checksum,omitempty"`
	Domains           []localSnapshotDomainHeader `json:"domains"`
	DomainBytes       int64                       `json:"domain_bytes"`
	Fence             *MigrationFence             `json:"fence,omitempty"`
	FenceControl      *SnapshotFenceControl       `json:"fence_control,omitempty"`
	DeletionFence     *DeletionFence              `json:"deletion_fence,omitempty"`
	ServingDrains     map[string]*ServingDrain    `json:"serving_drains,omitempty"`
	Checksum          string                      `json:"checksum"`
}

func localSnapshotChecksum(header localSnapshotHeader) string {
	header.Checksum = ""
	body, _ := json.Marshal(header)
	sum := xxh3.Hash128(body).Bytes()
	return fmt.Sprintf("%x", sum[:])
}

func payloadChecksum(payload []byte) string {
	sum := xxh3.Hash128(payload).Bytes()
	return fmt.Sprintf("%x", sum[:])
}

// snapshotJournalEntries returns the complete Authority application journal
// through target. The snapshot already carries the participant state at target;
// this stream exists so a fresh follower can rebuild the predecessor/hash chain
// and accept tail entries after target. Decisions are retained because aborted
// application sequences still belong to the durable hash chain.
func (a *Authority) snapshotJournalEntries(ctx context.Context, target uint64) ([]Entry, error) {
	return a.snapshotJournalEntriesLimited(ctx, target, MaxSnapshotBytes)
}

func (a *Authority) snapshotJournalEntriesLimited(ctx context.Context, target uint64, limit int64) ([]Entry, error) {
	var journal []Entry
	accumulator := snapshotJournalAccumulator{limit: limit}
	err := a.scanSnapshotJournal(ctx, target, func(entry Entry) error {
		if _, err := accumulator.add(entry); err != nil {
			return err
		}
		journal = accumulator.entries
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(journal) == 0 {
		return nil, errors.New("authority snapshot journal is empty")
	}
	return journal, nil
}

// snapshotJournalSections scans the retained journal once, retaining Entry
// structs for the image while directly building the canonical framed stream.
// It still holds the complete journal and stream simultaneously, but avoids
// materializing a second whole-journal stream after capture.
func (a *Authority) snapshotJournalSections(ctx context.Context, target uint64, limit int64) ([]Entry, int64, []byte, error) {
	accumulator := snapshotJournalAccumulator{limit: limit}
	body := bytes.Buffer{}
	var journal []Entry
	err := a.scanSnapshotJournal(ctx, target, func(entry Entry) error {
		record, err := accumulator.add(entry)
		if err != nil {
			return err
		}
		var frame [snapshotImageEntryFrameMax]byte
		binary.BigEndian.PutUint32(frame[:], uint32(len(record)))
		_, _ = body.Write(frame[:])
		_, _ = body.Write(record)
		journal = accumulator.entries
		return nil
	})
	if err != nil {
		return nil, 0, nil, err
	}
	if len(journal) == 0 || body.Len() == 0 {
		return nil, 0, nil, errors.New("authority snapshot journal is empty")
	}
	return journal, int64(len(journal)), body.Bytes(), nil
}

func (a *Authority) scanSnapshotJournal(ctx context.Context, target uint64, visit func(Entry) error) error {
	if target == 0 {
		return errors.New("authority snapshot journal requires a nonzero applied prefix")
	}
	return a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(entriesBucket)
		if bucket == nil {
			return ErrSequence
		}
		cursor := bucket.Cursor()
		var previous string
		var sequence, lastDecided uint64
		for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(key) != 8 {
				return ErrSequence
			}
			var entry Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return err
			}
			sequence++
			if binary.BigEndian.Uint64(key) != sequence || entry.Sequence != sequence || entry.Previous != previous ||
				entry.Hash != entryHash(entry) || entry.Epoch == 0 || entry.Incarnation == "" || entry.Domain == "" ||
				(entry.Decision != "" && entry.Decision != "commit" && entry.Decision != "abort") {
				return ErrSequence
			}
			if entry.Decision == "commit" || entry.Decision == "abort" {
				if entry.Sequence != lastDecided+1 {
					return ErrSequence
				}
				lastDecided = entry.Sequence
			}
			previous = entry.Hash
			if sequence > target {
				return errors.New("authority journal extends beyond the applied snapshot prefix")
			}
			if err := visit(entry); err != nil {
				return err
			}
		}
		if sequence != target {
			return fmt.Errorf("authority snapshot journal has %d entries for applied prefix %d", sequence, target)
		}
		return nil
	})
}

func (a *Authority) snapshotJournalStream(ctx context.Context, target uint64) (int64, []byte, error) {
	journal, err := a.snapshotJournalEntries(ctx, target)
	if err != nil {
		return 0, nil, err
	}
	count, stream, err := encodeSnapshotJournal(journal)
	if err != nil {
		return 0, nil, err
	}
	if count == 0 || len(stream) == 0 {
		return 0, nil, errors.New("authority snapshot journal is empty")
	}
	return count, stream, nil
}

// RegisterSnapshotParticipant makes a registered domain's native state part of
// a local Authority snapshot. Every domain must register both callbacks before
// snapshot creation; a partial image is never published.
func (a *Authority) RegisterSnapshotParticipant(domain string, participant SnapshotParticipant) error {
	if domain == "" || len(domain) > 128 || participant.Capture == nil || participant.Restore == nil {
		return errors.New("authority snapshot participant requires name and capture/restore callbacks")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrClosed
	}
	if a.state.Active || a.raft != nil || a.hashicorp != nil {
		return errors.New("cannot register a snapshot participant after consensus starts or activation")
	}
	if a.domains[domain] == nil || a.watermarks[domain] == nil {
		return errors.New("snapshot participant requires a registered domain and watermark")
	}
	if _, exists := a.snapshots[domain]; exists {
		return errors.New("authority snapshot participant already registered")
	}
	a.snapshots[domain] = participant
	return nil
}

// CreateLocalSnapshot captures one complete applied Authority prefix. It holds
// the common gate before entering Raft.CreateSnapshot, preserving the normal
// gate -> applyMu order. Every registered domain must participate. The full WAL
// remains authoritative; this is not InstallSnapshot or log compaction.
func (a *Authority) CreateLocalSnapshot(ctx context.Context) (raft.Snapshot, error) {
	if !a.cfg.Weighted {
		return raft.Snapshot{}, errors.New("local Authority snapshot requires weighted Raft")
	}
	if err := a.acquire(ctx); err != nil {
		return raft.Snapshot{}, err
	}
	defer a.release()
	fenced := a.migrationFenced()
	r, err := a.weightedRuntime()
	if err != nil {
		return raft.Snapshot{}, err
	}
	if s := a.Status(); !s.Active || s.Role != Leader {
		if !fenced {
			return raft.Snapshot{}, ErrNotLeader
		}
		v := r.engine.Status()
		if v.Role != "leader" || !v.Ready || v.Error != "" {
			return raft.Snapshot{}, ErrNotLeader
		}
	}
	barrier, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	err = r.engine.ReadBarrier(barrier)
	stop()
	if err != nil {
		return raft.Snapshot{}, errors.Join(ErrNotLeader, authorityRaftError(err))
	}
	snapshot, err := r.engine.CreateSnapshot(ctx, a.captureLocalSnapshot)
	if err != nil {
		return raft.Snapshot{}, err
	}
	return snapshot, nil
}

func (a *Authority) captureLocalSnapshot(ctx context.Context, meta raft.Snapshot) ([]byte, error) {
	status := a.Status()
	if (!status.Active || status.Role != Leader) && !a.migrationFenced() {
		return nil, ErrNotLeader
	}
	if status.Last != status.Committed || status.Applied != status.Committed || status.Pending {
		return nil, fmt.Errorf("%w: local snapshot requires a complete applied prefix", ErrNotReady)
	}
	sections, err := a.captureAppliedImage(ctx, status)
	if err != nil {
		return nil, err
	}
	return encodeWeightedLocalSnapshotSections(sections, weightedSnapshotMetadata{
		NodeID: a.cfg.NodeID, PeerNodeID: a.cfg.PeerNodeID, Role: a.cfg.Role,
		Consensus: status.Consensus, Generation: meta.Generation,
		LastIncludedIndex: meta.LastIncludedIndex, LastIncludedTerm: meta.LastIncludedTerm,
		Commit: meta.Commit, Applied: meta.Applied,
	})
}

// captureAppliedImage builds one engine-neutral image of the complete applied
// Authority prefix. Callers must hold a stable cut: either the Raft apply lock
// for a local snapshot or the consensus engine's serialized snapshot boundary.
func (a *Authority) captureAppliedImage(ctx context.Context, status Status) (encodedAuthoritySnapshotImage, error) {
	var deletionFence *DeletionFence
	if current, ok := a.DeletionFenceState(); ok {
		deletionFence = cloneDeletionFence(&current)
	}
	var servingDrains map[string]*ServingDrain
	if active := a.ServingDrains(); len(active) != 0 {
		servingDrains = make(map[string]*ServingDrain, len(active))
		for node, drain := range active {
			copy := drain
			copy.Evidence = append(json.RawMessage(nil), drain.Evidence...)
			servingDrains[node] = &copy
		}
	}
	var fence *MigrationFence
	var fenceControl *SnapshotFenceControl
	if current, ok := a.migrationFenceSnapshot(); ok {
		fence = cloneMigrationFence(&current)
		var err error
		fenceControl, err = a.migrationFenceSnapshotControl(current)
		if err != nil {
			return encodedAuthoritySnapshotImage{}, fmt.Errorf("capture migration fence control: %w", err)
		}
	}
	a.mu.RLock()
	participants := make(map[string]SnapshotParticipant, len(a.snapshots))
	for domain, participant := range a.snapshots {
		participants[domain] = participant
	}
	domains := make([]string, 0, len(a.domains))
	for domain := range a.domains {
		domains = append(domains, domain)
	}
	a.mu.RUnlock()
	if len(participants) != len(domains) {
		return encodedAuthoritySnapshotImage{}, errors.New("all authority domains require snapshot participants")
	}
	sort.Strings(domains)
	images := make([]SnapshotDomain, 0, len(domains))
	var domainBytes int64
	for _, domain := range domains {
		if err := ctx.Err(); err != nil {
			return encodedAuthoritySnapshotImage{}, err
		}
		applied := status.DomainApplied[domain]
		body, err := participants[domain].Capture(ctx, SnapshotDomain{
			Version: SnapshotDomainVersion, Domain: domain, Applied: applied,
		})
		if err != nil {
			return encodedAuthoritySnapshotImage{}, fmt.Errorf("capture authority domain %q: %w", domain, err)
		}
		if len(body) > 0 && int64(len(body)) > MaxSnapshotBytes-domainBytes {
			return encodedAuthoritySnapshotImage{}, errors.New("authority snapshot exceeds size limit")
		}
		domainBytes += int64(len(body))
		images = append(images, SnapshotDomain{
			Version: SnapshotDomainVersion, Domain: domain, Applied: applied, Payload: body,
		})
	}
	if domainBytes > MaxSnapshotBytes {
		return encodedAuthoritySnapshotImage{}, errors.New("authority snapshot domain bytes exceed limit")
	}
	journal, journalEntries, journalStream, err := a.snapshotJournalSections(ctx, status.Applied, MaxSnapshotBytes)
	if err != nil {
		return encodedAuthoritySnapshotImage{}, fmt.Errorf("capture authority journal: %w", err)
	}
	image := AuthoritySnapshotImage{
		AuthorityVersion: status.Version, ClusterID: a.cfg.ClusterID,
		SourceNodeID: a.cfg.NodeID, SourceIncarnation: a.cfg.Incarnation, SourceEpoch: a.cfg.Epoch,
		Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash,
		DomainApplied: cloneDomainApplied(status.DomainApplied), Journal: journal, Domains: images,
		Fence: fence, FenceControl: fenceControl,
		DeletionFence: deletionFence, ServingDrains: servingDrains,
	}
	domainSections, domainStream, err := encodeSnapshotDomains(images)
	if err != nil {
		return encodedAuthoritySnapshotImage{}, err
	}
	return encodedAuthoritySnapshotImage{
		Image: image, JournalEntries: journalEntries, JournalStream: journalStream,
		JournalBytes: int64(len(journalStream)), JournalChecksum: payloadChecksum(journalStream),
		Domains: domainSections, DomainStream: domainStream, DomainBytes: int64(len(domainStream)),
	}, nil
}

// weightedSnapshotMetadata contains exactly the consensus- and destination-
// scoped fields that a CPFSAUS1 wrapper injects around an engine-neutral
// Authority image. Ordinary weighted metadata remains absent from CPFSAIM1; a
// fenced CPFSAIM1 image carries only its explicit migration control proof.
type weightedSnapshotMetadata struct {
	NodeID            string
	PeerNodeID        string
	Role              Role
	Consensus         string
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Commit            uint64
	Applied           uint64
}

// encodeWeightedLocalSnapshot adapts neutral image sections into the frozen
// flat CPFSAUS1 v2 wrapper. The wrapper does not contain a CPFSAIM1 envelope;
// its header bytes, journal stream, domain stream, and checksums stay exactly
// as the pre-image implementation emitted them.
func encodeWeightedLocalSnapshot(image AuthoritySnapshotImage, meta weightedSnapshotMetadata) ([]byte, error) {
	sections, err := encodeAuthoritySnapshotImageSections(image)
	if err != nil {
		return nil, err
	}
	return encodeWeightedLocalSnapshotSections(sections, meta)
}

func encodeWeightedLocalSnapshotSections(sections encodedAuthoritySnapshotImage, meta weightedSnapshotMetadata) ([]byte, error) {
	image := sections.Image
	if err := validateWeightedSnapshotImage(image); err != nil {
		return nil, err
	}
	if sections.JournalEntries != int64(len(image.Journal)) ||
		sections.JournalBytes != int64(len(sections.JournalStream)) || sections.JournalBytes <= 0 ||
		sections.JournalChecksum != payloadChecksum(sections.JournalStream) ||
		sections.DomainBytes != int64(len(sections.DomainStream)) || sections.DomainBytes < 0 ||
		len(sections.Domains) != len(image.Domains) {
		return nil, errors.New("incomplete authority snapshot image sections")
	}
	authority := snapshotAuthorityStatus(Status{
		Version: image.AuthorityVersion, ClusterID: image.ClusterID,
		NodeID: meta.NodeID, PeerNodeID: meta.PeerNodeID,
		Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch,
		Role: meta.Role, Last: image.Last, Committed: image.Committed, Applied: image.Applied,
		HeadHash: image.HeadHash, DomainApplied: image.DomainApplied, Consensus: meta.Consensus,
	}, meta.Role)
	domains := make([]localSnapshotDomainHeader, len(sections.Domains))
	for index, domain := range sections.Domains {
		domains[index] = localSnapshotDomainHeader{
			Domain: domain.Domain, Applied: domain.Applied, Length: domain.Length, Checksum: domain.Checksum,
		}
	}
	version := localSnapshotJournalVersion
	if image.Fence != nil {
		version = localSnapshotFenceVersion
	}
	if image.FenceControl != nil && len(image.FenceControl.Evidence) != 0 {
		version = localSnapshotEvidenceVersion
	}
	if image.DeletionFence != nil {
		version = localSnapshotDeletionFenceVersion
	}
	if len(image.ServingDrains) != 0 {
		version = localSnapshotServingDrainVersion
	}
	header := localSnapshotHeader{
		Format: localSnapshotFormat, Version: version,
		ClusterID: image.ClusterID, NodeID: meta.NodeID, PeerNodeID: meta.PeerNodeID,
		Incarnation: image.SourceIncarnation, Epoch: image.SourceEpoch, Consensus: meta.Consensus,
		RaftGeneration: meta.Generation, LastIncludedIndex: meta.LastIncludedIndex,
		LastIncludedTerm: meta.LastIncludedTerm, RaftCommit: meta.Commit, RaftApplied: meta.Applied,
		Authority: authority, JournalEntries: sections.JournalEntries,
		JournalBytes: sections.JournalBytes, JournalChecksum: sections.JournalChecksum,
		Domains: domains, DomainBytes: sections.DomainBytes,
		Fence: cloneMigrationFence(image.Fence), FenceControl: cloneSnapshotFenceControl(image.FenceControl),
		DeletionFence: cloneDeletionFence(image.DeletionFence),
		ServingDrains: cloneServingDrains(image.ServingDrains),
	}
	header.Checksum = localSnapshotChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	if len(body) == 0 || len(body) > localSnapshotHeaderMax {
		return nil, errors.New("authority snapshot header exceeds limit")
	}
	if int64(12+len(body)+len(sections.JournalStream)+len(sections.DomainStream)) > MaxSnapshotBytes {
		return nil, errors.New("authority snapshot exceeds size limit")
	}
	result := make([]byte, 12+len(body)+len(sections.JournalStream)+len(sections.DomainStream))
	copy(result[:8], localSnapshotMagic)
	binary.BigEndian.PutUint32(result[8:12], uint32(len(body)))
	copy(result[12:], body)
	copy(result[12+len(body):], sections.JournalStream)
	copy(result[12+len(body)+len(sections.JournalStream):], sections.DomainStream)
	return result, nil
}

func snapshotAuthorityStatus(status Status, role Role) Status {
	status.Ready, status.Active, status.Pending = false, false, false
	status.Role = role
	status.FenceID, status.LeaderID = "", ""
	status.Term, status.Activation, status.VotingReady = 0, 0, false
	if status.DomainApplied != nil {
		applied := make(map[string]uint64, len(status.DomainApplied))
		for domain, seq := range status.DomainApplied {
			applied[domain] = seq
		}
		status.DomainApplied = applied
	}
	return status
}

func decodeLocalSnapshot(payload []byte) (localSnapshotHeader, []SnapshotDomain, []Entry, error) {
	var header localSnapshotHeader
	if len(payload) < 12 || string(payload[:8]) != localSnapshotMagic {
		return header, nil, nil, errors.New("invalid authority snapshot magic")
	}
	headerLength := binary.BigEndian.Uint32(payload[8:12])
	if headerLength == 0 || headerLength > localSnapshotHeaderMax || int64(12+headerLength) > MaxSnapshotBytes {
		return header, nil, nil, errors.New("invalid authority snapshot header length")
	}
	end := 12 + int(headerLength)
	if end > len(payload) {
		return header, nil, nil, errors.New("truncated authority snapshot header")
	}
	if err := json.Unmarshal(payload[12:end], &header); err != nil {
		return header, nil, nil, err
	}
	if header.Format != localSnapshotFormat || (header.Version != localSnapshotServingDrainVersion && header.Version != localSnapshotDeletionFenceVersion &&
		header.Version != localSnapshotVersion && header.Version != localSnapshotFenceVersion &&
		header.Version != localSnapshotEvidenceVersion && header.Version != localSnapshotLegacyVersion) ||
		header.Checksum == "" || header.Checksum != localSnapshotChecksum(header) {
		return header, nil, nil, errors.New("unsupported or corrupt authority snapshot header")
	}
	if header.Version != localSnapshotServingDrainVersion && len(header.ServingDrains) != 0 {
		return header, nil, nil, errors.New("CPFSAUS1 below v6 carries unsupported serving drain metadata")
	}
	if header.Version == localSnapshotServingDrainVersion && len(header.ServingDrains) == 0 {
		return header, nil, nil, errors.New("CPFSAUS1 v6 lacks serving drain metadata")
	}
	if header.Version != localSnapshotDeletionFenceVersion && header.Version != localSnapshotServingDrainVersion && header.DeletionFence != nil {
		return header, nil, nil, errors.New("CPFSAUS1 below v5 carries unsupported deletion fence metadata")
	}
	if header.Version == localSnapshotDeletionFenceVersion && header.DeletionFence == nil {
		return header, nil, nil, errors.New("CPFSAUS1 v5 lacks deletion fence metadata")
	}
	if (header.Version == localSnapshotDeletionFenceVersion || header.Version == localSnapshotServingDrainVersion) && header.Fence != nil && header.FenceControl == nil {
		return header, nil, nil, errors.New("CPFSAUS1 v5+ migration fence lacks its control marker")
	}
	if header.Version == localSnapshotVersion && (header.Fence != nil || header.FenceControl != nil) {
		return header, nil, nil, errors.New("CPFSAUS1 v2 carries unsupported migration fence metadata")
	}
	if header.Version == localSnapshotFenceVersion && header.Fence == nil {
		return header, nil, nil, errors.New("CPFSAUS1 v3 lacks migration fence metadata")
	}
	if header.Version == localSnapshotFenceVersion && header.FenceControl != nil && len(header.FenceControl.Evidence) != 0 {
		return header, nil, nil, errors.New("CPFSAUS1 v3 carries unsupported owner evidence")
	}
	if header.Version == localSnapshotEvidenceVersion && (header.Fence == nil || header.FenceControl == nil || len(header.FenceControl.Evidence) == 0) {
		return header, nil, nil, errors.New("CPFSAUS1 v4 lacks migration fence owner evidence")
	}
	if len(header.Domains) == 0 || len(header.Domains) > localSnapshotMaxDomains || header.DomainBytes < 0 || header.DomainBytes > MaxSnapshotBytes {
		return header, nil, nil, errors.New("invalid authority snapshot domain count or size")
	}
	offset := end
	var journal []Entry
	if header.Version >= localSnapshotJournalVersion {
		if header.JournalEntries <= 0 || header.JournalBytes <= 0 || header.JournalChecksum == "" ||
			header.JournalBytes > MaxSnapshotBytes-header.DomainBytes ||
			header.JournalBytes > int64(len(payload)-offset) {
			return header, nil, nil, errors.New("invalid authority snapshot journal header")
		}
		stream := payload[offset : offset+int(header.JournalBytes)]
		if payloadChecksum(stream) != header.JournalChecksum {
			return header, nil, nil, errors.New("authority snapshot journal checksum mismatch")
		}
		var err error
		journal, err = decodeSnapshotJournal(stream, header.JournalEntries, header.JournalBytes)
		if err != nil {
			return header, nil, nil, err
		}
		offset += int(header.JournalBytes)
	} else if header.JournalEntries != 0 || header.JournalBytes != 0 || header.JournalChecksum != "" {
		return header, nil, nil, errors.New("legacy authority snapshot carries journal fields")
	}
	sections := make([]snapshotDomainSection, len(header.Domains))
	for index, domain := range header.Domains {
		sections[index] = snapshotDomainSection{
			Version: SnapshotDomainVersion, Domain: domain.Domain, Applied: domain.Applied,
			Length: domain.Length, Checksum: domain.Checksum,
		}
	}
	if header.DomainBytes > int64(len(payload)-offset) {
		return header, nil, nil, errors.New("truncated authority snapshot domain payload")
	}
	domains, err := decodeSnapshotDomains(sections, payload[offset:offset+int(header.DomainBytes)], header.DomainBytes)
	if err != nil {
		return header, nil, nil, err
	}
	offset += int(header.DomainBytes)
	if offset != len(payload) {
		return header, nil, nil, errors.New("authority snapshot has trailing bytes")
	}
	if header.Version >= localSnapshotJournalVersion {
		image := authoritySnapshotImageFromLocal(header, journal, domains)
		// CPFSAUS1 v2 has always required its Authority domain map, journal
		// commit watermarks, and section framing to agree exactly. Keep that
		// frozen weighted rule at the low-level decoder so no same-package
		// production entry can consume a merely neutral-valid domain set. The
		// standalone CPFSAIM1 codec remains the layer that permits an extra
		// registered domain at Applied=0.
		if err := validateWeightedSnapshotImage(image); err != nil {
			return header, nil, nil, err
		}
	}
	return header, domains, journal, nil
}

func authoritySnapshotImageFromLocal(header localSnapshotHeader, journal []Entry, domains []SnapshotDomain) AuthoritySnapshotImage {
	return AuthoritySnapshotImage{
		AuthorityVersion: header.Authority.Version, ClusterID: header.ClusterID,
		SourceNodeID: header.NodeID, SourceIncarnation: header.Incarnation, SourceEpoch: header.Epoch,
		Last: header.Authority.Last, Committed: header.Authority.Committed, Applied: header.Authority.Applied,
		HeadHash: header.Authority.HeadHash, DomainApplied: cloneDomainApplied(header.Authority.DomainApplied),
		Journal: cloneSnapshotEntries(journal), Domains: cloneSnapshotDomains(domains),
		Fence: cloneMigrationFence(header.Fence), FenceControl: cloneSnapshotFenceControl(header.FenceControl),
		DeletionFence: cloneDeletionFence(header.DeletionFence),
		ServingDrains: cloneServingDrains(header.ServingDrains),
	}
}

func decodeLocalSnapshotImage(payload []byte) (localSnapshotHeader, AuthoritySnapshotImage, error) {
	header, domains, journal, err := decodeLocalSnapshot(payload)
	if err != nil {
		return header, AuthoritySnapshotImage{}, err
	}
	if header.Version < localSnapshotJournalVersion {
		return header, AuthoritySnapshotImage{}, errors.New("authority snapshot image requires a CPFSAUS1 journal")
	}
	image := authoritySnapshotImageFromLocal(header, journal, domains)
	if err := validateWeightedSnapshotImage(image); err != nil {
		return header, AuthoritySnapshotImage{}, err
	}
	return header, image, nil
}

// RestoreLocalSnapshot validates an opaque payload against this node's retained
// journal, then restores every participant before Raft replays the tail. It is
// intended for raft.Config.RestoreSnapshot and must not acquire the Authority
// gate because StartWeightedRaft already owns it.
func (a *Authority) RestoreLocalSnapshot(ctx context.Context, snapshot raft.Snapshot) error {
	header, domains, _, err := a.inspectLocalSnapshot(ctx, snapshot)
	if err != nil {
		localErr := err
		if err = ctx.Err(); err != nil {
			return errors.Join(localErr, err)
		}
		// A runtime InstallSnapshot persists its Raft anchor before invoking this
		// callback. Only a payload that independently validates as a complete v2
		// cut can be classified for recovery; corrupt snapshots and destination
		// identity mismatches stay ordinary fail-closed errors.
		independentHeader, independentImage, independentErr := inspectSnapshotForConfig(a.cfg, snapshot)
		if independentErr != nil {
			return errors.Join(localErr, fmt.Errorf("validate snapshot as a startup base: %w", independentErr))
		}
		independentDomains := cloneSnapshotDomains(independentImage.Domains)
		independentJournal := cloneSnapshotEntries(independentImage.Journal)
		materialized, restartable, classifyErr := a.classifyLocalSnapshotReplacement(ctx, independentHeader, independentJournal)
		if classifyErr != nil {
			return errors.Join(localErr, classifyErr)
		}
		if materialized {
			// Startup installed this exact cut as the destination Authority base
			// before opening native domains. The payload header retains the source
			// NodeID, so local inspection cannot apply its normal same-node identity
			// rule. The independently validated journal and the exact local base
			// status above prove that this is the same committed application state.
			header, domains = independentHeader, independentDomains
		} else if restartable {
			state := snapshotRestartState(snapshot, independentHeader, a.cfg, a.localCommitted())
			a.setSnapshotRestartRequired(state)
			return fmt.Errorf("%w: generation=%d index=%d term=%d source=%s destination=%s local_committed=%d",
				ErrSnapshotRestartRequired, state.Generation, state.LastIncludedIndex, state.LastIncludedTerm,
				state.SourceNodeID, state.DestinationNodeID, state.LocalCommitted)
		} else {
			return localErr
		}
	}
	if err := a.validateSnapshotFenceRestore(header.Fence, header.FenceControl, a.Status()); err != nil {
		return err
	}
	a.mu.RLock()
	participants := make(map[string]SnapshotParticipant, len(a.snapshots))
	for domain, participant := range a.snapshots {
		participants[domain] = participant
	}
	a.mu.RUnlock()
	if len(participants) != len(domains) {
		return errors.New("all authority domains require snapshot participants")
	}
	for _, domain := range domains {
		participant, ok := participants[domain.Domain]
		if !ok {
			return fmt.Errorf("authority snapshot has unregistered domain %q", domain.Domain)
		}
		if domain.Applied != header.Authority.DomainApplied[domain.Domain] {
			return fmt.Errorf("authority snapshot domain %q watermark differs from captured status", domain.Domain)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		domain.Payload = append([]byte(nil), domain.Payload...)
		if err := participant.Restore(ctx, domain); err != nil {
			return fmt.Errorf("restore authority domain %q: %w", domain.Domain, err)
		}
	}
	if header.Fence != nil {
		status := a.Status()
		if err := a.persistSnapshotFence(header.Fence, header.FenceControl, status); err != nil {
			return fmt.Errorf("restore migration fence: %w", err)
		}
	}
	if err := a.persistSnapshotDeletionFence(header.DeletionFence); err != nil {
		return fmt.Errorf("restore deletion fence: %w", err)
	}
	if err := a.persistSnapshotServingDrains(header.ServingDrains); err != nil {
		return fmt.Errorf("restore serving drains: %w", err)
	}
	return nil
}

// classifyLocalSnapshotReplacement distinguishes an exact base that startup
// already installed from a behind-but-matching local journal that needs a
// restart. An ahead, divergent or otherwise unverifiable journal is not eligible
// for either path. RestoreLocalSnapshot calls it without the Authority gate.
func (a *Authority) classifyLocalSnapshotReplacement(ctx context.Context, header localSnapshotHeader, journal []Entry) (materialized, restartable bool, err error) {
	status, _ := a.snapshotState()
	target := header.Authority.Applied
	if status.ClusterID != a.cfg.ClusterID || status.NodeID != a.cfg.NodeID || status.PeerNodeID != a.cfg.PeerNodeID ||
		status.Incarnation != a.cfg.Incarnation || status.Epoch != a.cfg.Epoch || status.Role != a.cfg.Role ||
		status.Consensus != "weighted-raft" || status.Committed > target || status.Applied > status.Committed ||
		status.Committed > status.Last {
		return false, false, errors.New("local Authority state is not a replaceable snapshot prefix")
	}
	if status.Committed > 0 {
		if status.Committed > uint64(len(journal)) || status.HeadHash != journal[status.Committed-1].Hash {
			return false, false, errors.New("local Authority head differs from the snapshot journal")
		}
	}
	err = a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(entriesBucket)
		if bucket == nil {
			return ErrSequence
		}
		for sequence := uint64(1); sequence <= status.Committed; sequence++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			value := bucket.Get(seqKey(sequence))
			if value == nil {
				return errors.New("local Authority prefix is missing a journal entry")
			}
			expected, err := json.Marshal(journal[sequence-1])
			if err != nil {
				return err
			}
			if !bytes.Equal(value, expected) {
				return errors.New("local Authority journal diverges from the snapshot prefix")
			}
		}
		return nil
	})
	if err != nil {
		return false, false, err
	}
	if status.Committed != target {
		return false, true, nil
	}
	if status.Last != target || status.Applied != target ||
		status.HeadHash != header.Authority.HeadHash || len(status.DomainApplied) != len(header.Authority.DomainApplied) {
		return false, true, nil
	}
	for domain, sequence := range header.Authority.DomainApplied {
		if status.DomainApplied[domain] != sequence {
			return false, true, nil
		}
	}
	return true, false, nil
}

func (a *Authority) localCommitted() uint64 {
	status, _ := a.snapshotState()
	return status.Committed
}

func snapshotRestartState(snapshot raft.Snapshot, header localSnapshotHeader, cfg Config, localCommitted uint64) SnapshotRestartState {
	sum := sha256.Sum256(snapshot.Payload)
	return SnapshotRestartState{
		Generation: snapshot.Generation, LastIncludedIndex: snapshot.LastIncludedIndex,
		LastIncludedTerm: snapshot.LastIncludedTerm, Commit: snapshot.Commit, Applied: snapshot.Applied,
		PayloadSHA256: hex.EncodeToString(sum[:]), SourceNodeID: header.NodeID,
		DestinationNodeID: cfg.NodeID, LocalCommitted: localCommitted,
	}
}

func (a *Authority) setSnapshotRestartRequired(state SnapshotRestartState) {
	a.restartMu.Lock()
	if !a.restartSet || state.Generation > a.restart.Generation ||
		state.Generation == a.restart.Generation && (state.LastIncludedIndex > a.restart.LastIncludedIndex ||
			state.LastIncludedIndex == a.restart.LastIncludedIndex && state.LastIncludedTerm > a.restart.LastIncludedTerm) {
		a.restart = state
		a.restartSet = true
	}
	a.restartMu.Unlock()
}

// SnapshotRestartRequired returns the highest runtime InstallSnapshot cut that
// was durably published but could not be materialized in this process.
func (a *Authority) SnapshotRestartRequired() (SnapshotRestartState, bool) {
	a.restartMu.RLock()
	defer a.restartMu.RUnlock()
	return a.restart, a.restartSet
}

// InspectLocalSnapshot validates a CPFSAUS1 payload against this node's retained
// journal without restoring a participant or replaying Raft. Startup can use
// the returned cut and domain images to install fresh native paths before
// opening their final handles. Participant completeness is checked later by
// RestoreLocalSnapshot, after those domains are registered.
func (a *Authority) InspectLocalSnapshot(ctx context.Context, snapshot raft.Snapshot) (LocalSnapshotInfo, error) {
	header, domains, journal, err := a.inspectLocalSnapshot(ctx, snapshot)
	if err != nil {
		return LocalSnapshotInfo{}, err
	}
	info := LocalSnapshotInfo{
		Generation: header.RaftGeneration, LastIncludedIndex: header.LastIncludedIndex,
		LastIncludedTerm: header.LastIncludedTerm, Commit: header.RaftCommit, Applied: header.RaftApplied,
		Authority: header.Authority, Journal: make([]Entry, len(journal)), Domains: make([]SnapshotDomain, len(domains)),
		Fence: cloneMigrationFence(header.Fence),
	}
	for index, entry := range journal {
		entry.Payload = append([]byte(nil), entry.Payload...)
		info.Journal[index] = entry
	}
	for index, domain := range domains {
		domain.Payload = append([]byte(nil), domain.Payload...)
		info.Domains[index] = domain
	}
	return info, nil
}

func (a *Authority) inspectLocalSnapshot(ctx context.Context, snapshot raft.Snapshot) (localSnapshotHeader, []SnapshotDomain, []Entry, error) {
	header, domains, journal, err := decodeLocalSnapshot(snapshot.Payload)
	if err != nil {
		return header, nil, nil, err
	}
	if header.ClusterID != a.cfg.ClusterID || header.NodeID != a.cfg.NodeID || header.PeerNodeID != a.cfg.PeerNodeID ||
		header.Incarnation != a.cfg.Incarnation || header.Epoch != a.cfg.Epoch || header.Consensus != "weighted-raft" ||
		header.RaftGeneration != snapshot.Generation || header.LastIncludedIndex != snapshot.LastIncludedIndex ||
		header.LastIncludedTerm != snapshot.LastIncludedTerm || header.RaftCommit != snapshot.Commit || header.RaftApplied != snapshot.Applied {
		return header, nil, nil, errors.New("authority snapshot identity or Raft prefix mismatch")
	}
	if header.Authority.Version != Version || header.Authority.ClusterID != a.cfg.ClusterID || header.Authority.NodeID != a.cfg.NodeID ||
		header.Authority.PeerNodeID != a.cfg.PeerNodeID || header.Authority.Incarnation != a.cfg.Incarnation ||
		header.Authority.Epoch != a.cfg.Epoch || header.Authority.Consensus != "weighted-raft" ||
		header.Authority.Last != header.Authority.Committed || header.Authority.Applied != header.Authority.Committed || header.Authority.Pending {
		return header, nil, nil, errors.New("invalid authority snapshot status")
	}
	if err := a.validateSnapshotFenceRestore(header.Fence, header.FenceControl, a.Status()); err != nil {
		return header, nil, nil, err
	}
	if err := a.validateLocalSnapshotPrefix(ctx, header); err != nil {
		return header, nil, nil, err
	}
	if header.Version >= localSnapshotJournalVersion {
		if err := a.validateLocalSnapshotJournal(ctx, header, journal); err != nil {
			return header, nil, nil, err
		}
	}
	return header, domains, journal, nil
}

func (a *Authority) validateLocalSnapshotJournal(ctx context.Context, header localSnapshotHeader, journal []Entry) error {
	return a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(entriesBucket)
		if bucket == nil {
			return ErrSequence
		}
		cursor := bucket.Cursor()
		key, value := cursor.Seek(seqKey(1))
		for index, expected := range journal {
			if err := ctx.Err(); err != nil {
				return err
			}
			if key == nil || len(key) != 8 || binary.BigEndian.Uint64(key) != expected.Sequence {
				return errors.New("authority snapshot journal is missing from the retained journal")
			}
			expectedBody, err := json.Marshal(expected)
			if err != nil {
				return err
			}
			if !bytes.Equal(value, expectedBody) {
				var actual Entry
				if err = json.Unmarshal(value, &actual); err != nil {
					return err
				}
				return fmt.Errorf("authority snapshot journal entry %d differs from the retained journal", index+1)
			}
			key, value = cursor.Next()
		}
		if len(journal) == 0 || journal[len(journal)-1].Sequence != header.Authority.Applied {
			return errors.New("authority snapshot journal does not cover the retained prefix")
		}
		return nil
	})
}

func (a *Authority) validateLocalSnapshotPrefix(ctx context.Context, header localSnapshotHeader) error {
	status, _ := a.snapshotState()
	target := header.Authority.Applied
	if status.NodeID != a.cfg.NodeID || status.ClusterID != a.cfg.ClusterID || status.Incarnation != a.cfg.Incarnation || status.Epoch != a.cfg.Epoch ||
		status.Last < target || status.Committed < target || status.Applied < target {
		return errors.New("authority snapshot prefix is ahead of the retained journal")
	}
	if target > 0 {
		entry, err := a.getEntry(target)
		if err != nil {
			return err
		}
		if entry.Sequence != target || entry.Hash != header.Authority.HeadHash {
			return errors.New("authority snapshot head hash differs from retained journal")
		}
	} else if header.Authority.HeadHash != "" {
		return errors.New("empty authority snapshot carries a head hash")
	}
	watermarks := make(map[string]uint64)
	err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(entriesBucket)
		if bucket == nil {
			return ErrSequence
		}
		cursor := bucket.Cursor()
		for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			var entry Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return err
			}
			if entry.Sequence > target {
				break
			}
			if entry.Decision == "commit" {
				watermarks[entry.Domain] = entry.Sequence
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(watermarks) != len(header.Authority.DomainApplied) {
		return errors.New("authority snapshot domain watermarks differ from retained journal")
	}
	for domain, seq := range watermarks {
		if header.Authority.DomainApplied[domain] != seq {
			return errors.New("authority snapshot domain watermarks differ from retained journal")
		}
	}
	return nil
}
