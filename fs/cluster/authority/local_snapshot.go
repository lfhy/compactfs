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
	SnapshotDomainVersion      = 1
	localSnapshotVersion       = 2
	localSnapshotLegacyVersion = 1
	localSnapshotHeaderMax     = 64 << 10
	localSnapshotMagic         = "CPFSAUS1"
	localSnapshotMaxDomains    = 64
	localSnapshotEntryFrameMax = 4
	localSnapshotMaxEntryBytes = 64 << 20
	localSnapshotFormat        = "compactfs-authority-local-snapshot"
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
}

// SnapshotParticipant couples one registered event domain to its native state
// capture and startup restore. Both callbacks run without an Authority gate.
// Capture runs with Raft Apply serialized; it must read one stable native state
// whose marker equals cut.Applied. Restore is called before retained Raft tail
// replay and must fail closed rather than install into an active target.
type SnapshotParticipant struct {
	Capture func(context.Context, SnapshotDomain) ([]byte, error)
	Restore func(context.Context, SnapshotDomain) error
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

// snapshotJournalStream returns the complete Authority application journal
// through target as length-framed JSON entries. The snapshot already carries
// the participant state at target; this stream exists so a fresh follower can
// rebuild the predecessor/hash chain and accept tail entries after target.
// Decisions are retained because aborted application sequences still belong to
// the durable hash chain.
func (a *Authority) snapshotJournalStream(ctx context.Context, target uint64) (int64, []byte, error) {
	if target == 0 {
		return 0, nil, errors.New("authority snapshot journal requires a nonzero applied prefix")
	}
	var count int64
	body := bytes.Buffer{}
	err := a.db.View(func(tx *bolt.Tx) error {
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
			record, err := json.Marshal(entry)
			if err != nil {
				return err
			}
			if len(record) == 0 || len(record) > localSnapshotMaxEntryBytes || int64(len(record)) > MaxSnapshotBytes || body.Len()+localSnapshotEntryFrameMax+len(record) > int(MaxSnapshotBytes) {
				return errors.New("authority snapshot journal exceeds size limit")
			}
			var frame [localSnapshotEntryFrameMax]byte
			binary.BigEndian.PutUint32(frame[:], uint32(len(record)))
			body.Write(frame[:])
			body.Write(record)
			count++
		}
		if sequence != target {
			return fmt.Errorf("authority snapshot journal has %d entries for applied prefix %d", sequence, target)
		}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	if count == 0 || body.Len() == 0 {
		return 0, nil, errors.New("authority snapshot journal is empty")
	}
	return count, body.Bytes(), nil
}

func decodeSnapshotJournal(stream []byte, count, size int64) ([]Entry, error) {
	if count <= 0 || size <= 0 || int64(len(stream)) != size {
		return nil, errors.New("invalid authority snapshot journal size")
	}
	entries := make([]Entry, 0, min(count, 1<<20))
	var previous string
	offset := 0
	for index := int64(0); index < count; index++ {
		if len(stream)-offset < localSnapshotEntryFrameMax {
			return nil, errors.New("truncated authority snapshot journal frame")
		}
		length := int(binary.BigEndian.Uint32(stream[offset : offset+localSnapshotEntryFrameMax]))
		offset += localSnapshotEntryFrameMax
		if length == 0 || length > localSnapshotMaxEntryBytes || length > len(stream)-offset {
			return nil, errors.New("invalid authority snapshot journal frame length")
		}
		var entry Entry
		if err := json.Unmarshal(stream[offset:offset+length], &entry); err != nil {
			return nil, err
		}
		offset += length
		if entry.Sequence != uint64(index+1) || entry.Sequence == 0 || entry.Previous != previous ||
			entry.Hash != entryHash(entry) || entry.Epoch == 0 || entry.Incarnation == "" || entry.Domain == "" ||
			(entry.Decision != "" && entry.Decision != "commit" && entry.Decision != "abort") {
			return nil, errors.New("invalid authority snapshot journal entry")
		}
		previous = entry.Hash
		entries = append(entries, entry)
	}
	if offset != len(stream) {
		return nil, errors.New("authority snapshot journal has trailing bytes")
	}
	return entries, nil
}

func validateSnapshotJournal(header localSnapshotHeader, entries []Entry) error {
	target := header.Authority.Applied
	if target == 0 || int64(len(entries)) != header.JournalEntries || entries[len(entries)-1].Sequence != target {
		return errors.New("authority snapshot journal does not cover the applied prefix")
	}
	watermarks := make(map[string]uint64)
	var decided uint64
	for _, entry := range entries {
		if entry.Sequence == 0 || entry.Sequence > target || entry.Epoch > header.Authority.Epoch ||
			entry.Incarnation == "" || entry.Domain == "" || entry.Hash != entryHash(entry) {
			return errors.New("invalid authority snapshot journal entry identity")
		}
		if entry.Decision != "" {
			if entry.Sequence != decided+1 {
				return errors.New("authority snapshot journal has a noncontiguous decision")
			}
			decided = entry.Sequence
		}
		if entry.Decision == "commit" {
			watermarks[entry.Domain] = entry.Sequence
		}
	}
	if entries[len(entries)-1].Hash != header.Authority.HeadHash || decided != target ||
		len(watermarks) != len(header.Authority.DomainApplied) {
		return errors.New("authority snapshot journal head or decision watermark mismatch")
	}
	for domain, sequence := range watermarks {
		if header.Authority.DomainApplied[domain] != sequence {
			return errors.New("authority snapshot journal domain watermark mismatch")
		}
	}
	return nil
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
	if a.state.Active || a.raft != nil {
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
	r, err := a.weightedRuntime()
	if err != nil {
		return raft.Snapshot{}, err
	}
	if s := a.Status(); !s.Active || s.Role != Leader {
		return raft.Snapshot{}, ErrNotLeader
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
	if !status.Active || status.Role != Leader {
		return nil, ErrNotLeader
	}
	if status.Last != status.Committed || status.Applied != status.Committed || status.Pending {
		return nil, fmt.Errorf("%w: local snapshot requires a complete applied prefix", ErrNotReady)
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
		return nil, errors.New("all authority domains require snapshot participants")
	}
	sort.Strings(domains)
	header := localSnapshotHeader{
		Format: localSnapshotFormat, Version: localSnapshotVersion,
		ClusterID: a.cfg.ClusterID, NodeID: a.cfg.NodeID, PeerNodeID: a.cfg.PeerNodeID,
		Incarnation: a.cfg.Incarnation, Epoch: a.cfg.Epoch, Consensus: status.Consensus,
		RaftGeneration: meta.Generation, LastIncludedIndex: meta.LastIncludedIndex,
		LastIncludedTerm: meta.LastIncludedTerm, RaftCommit: meta.Commit, RaftApplied: meta.Applied,
		Authority: snapshotAuthorityStatus(status, a.cfg.Role),
	}
	payloads := make([]byte, 0)
	for _, domain := range domains {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		applied := header.Authority.DomainApplied[domain]
		body, err := participants[domain].Capture(ctx, SnapshotDomain{
			Version: SnapshotDomainVersion, Domain: domain, Applied: applied,
		})
		if err != nil {
			return nil, fmt.Errorf("capture authority domain %q: %w", domain, err)
		}
		if len(body) > 0 && int64(len(body)) > MaxSnapshotBytes-int64(len(payloads)) {
			return nil, errors.New("authority snapshot exceeds size limit")
		}
		header.Domains = append(header.Domains, localSnapshotDomainHeader{
			Domain: domain, Applied: applied, Length: int64(len(body)), Checksum: payloadChecksum(body),
		})
		header.DomainBytes += int64(len(body))
		payloads = append(payloads, body...)
	}
	if header.DomainBytes > MaxSnapshotBytes || int64(len(payloads)) != header.DomainBytes {
		return nil, errors.New("authority snapshot domain bytes exceed limit")
	}
	journalEntries, journalStream, err := a.snapshotJournalStream(ctx, header.Authority.Applied)
	if err != nil {
		return nil, fmt.Errorf("capture authority journal: %w", err)
	}
	header.JournalEntries, header.JournalBytes = journalEntries, int64(len(journalStream))
	header.JournalChecksum = payloadChecksum(journalStream)
	if header.JournalBytes <= 0 || header.JournalBytes > MaxSnapshotBytes-header.DomainBytes {
		return nil, errors.New("authority snapshot journal and domains exceed size limit")
	}
	header.Checksum = localSnapshotChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	if len(body) == 0 || len(body) > localSnapshotHeaderMax {
		return nil, errors.New("authority snapshot header exceeds limit")
	}
	if int64(12+len(body)+len(journalStream)+len(payloads)) > MaxSnapshotBytes {
		return nil, errors.New("authority snapshot exceeds size limit")
	}
	result := make([]byte, 12+len(body)+len(journalStream)+len(payloads))
	copy(result[:8], localSnapshotMagic)
	binary.BigEndian.PutUint32(result[8:12], uint32(len(body)))
	copy(result[12:], body)
	copy(result[12+len(body):], journalStream)
	copy(result[12+len(body)+len(journalStream):], payloads)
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
	if header.Format != localSnapshotFormat || (header.Version != localSnapshotVersion && header.Version != localSnapshotLegacyVersion) ||
		header.Checksum == "" || header.Checksum != localSnapshotChecksum(header) {
		return header, nil, nil, errors.New("unsupported or corrupt authority snapshot header")
	}
	if len(header.Domains) == 0 || len(header.Domains) > localSnapshotMaxDomains || header.DomainBytes < 0 || header.DomainBytes > MaxSnapshotBytes {
		return header, nil, nil, errors.New("invalid authority snapshot domain count or size")
	}
	offset := end
	var journal []Entry
	if header.Version == localSnapshotVersion {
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
		if err = validateSnapshotJournal(header, journal); err != nil {
			return header, nil, nil, err
		}
		offset += int(header.JournalBytes)
	} else if header.JournalEntries != 0 || header.JournalBytes != 0 || header.JournalChecksum != "" {
		return header, nil, nil, errors.New("legacy authority snapshot carries journal fields")
	}
	var expected int64
	domains := make([]SnapshotDomain, 0, len(header.Domains))
	for index, item := range header.Domains {
		if item.Domain == "" || len(item.Domain) > 128 || item.Length < 0 || item.Length > MaxSnapshotBytes ||
			index > 0 && header.Domains[index-1].Domain >= item.Domain || item.Checksum == "" {
			return header, nil, nil, errors.New("invalid authority snapshot domain header")
		}
		if item.Length > int64(len(payload)-offset) {
			return header, nil, nil, errors.New("truncated authority snapshot domain payload")
		}
		expected += item.Length
		if expected > header.DomainBytes {
			return header, nil, nil, errors.New("authority snapshot domain bytes overflow")
		}
		body := payload[offset : offset+int(item.Length)]
		if payloadChecksum(body) != item.Checksum {
			return header, nil, nil, fmt.Errorf("authority snapshot domain %q checksum mismatch", item.Domain)
		}
		domains = append(domains, SnapshotDomain{
			Version: SnapshotDomainVersion, Domain: item.Domain, Applied: item.Applied,
			Payload: append([]byte(nil), body...),
		})
		offset += int(item.Length)
	}
	if expected != header.DomainBytes || offset != len(payload) {
		return header, nil, nil, errors.New("authority snapshot has trailing or missing domain bytes")
	}
	return header, domains, journal, nil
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
		independentHeader, independentDomains, independentJournal, independentErr := inspectSnapshotForConfig(a.cfg, snapshot)
		if independentErr != nil {
			return errors.Join(localErr, fmt.Errorf("validate snapshot as a startup base: %w", independentErr))
		}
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
	if err := a.validateLocalSnapshotPrefix(ctx, header); err != nil {
		return header, nil, nil, err
	}
	if header.Version == localSnapshotVersion {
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
