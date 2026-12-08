package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/zeebo/xxh3"
)

const (
	// SnapshotImageVersion is the standalone engine-neutral image format
	// version carried by CPFSAIM1. It is independent of CPFSAUS1 versions and
	// never becomes an inner envelope of the weighted wrapper.
	// SnapshotImageVersion is the current standalone image version. Version 2
	// added the migration fence and its control marker; version 3 may also carry
	// the canonical owner evidence of an atomic fence/hold; version 4 may also
	// carry a replicated deletion-fence record; version 5 may also carry the
	// active per-member serving drain records.
	SnapshotImageVersion              = 5
	snapshotImageDeletionFenceVersion = 4
	snapshotImageFenceVersion         = 2
	snapshotImageEvidenceVersion      = 3
	snapshotImageLegacyVersion        = 1
	// SnapshotImageFormat identifies the standalone engine-neutral image.
	SnapshotImageFormat = "compactfs-authority-snapshot-image"

	snapshotImageMagic          = "CPFSAIM1"
	snapshotImageHeaderMax      = 64 << 10
	snapshotImageMaxDomains     = 64
	snapshotImageEntryFrameMax  = 4
	snapshotImageMaxEntryBytes  = 64 << 20
	snapshotImageMaxDomainBytes = MaxSnapshotBytes
)

// ErrSnapshotImageDigestMismatch reports that a neutral image does not match a
// caller-supplied SHA-256 expectation. It is corruption/version detection, not
// proof of a source writer or a substitute for group fencing.
var ErrSnapshotImageDigestMismatch = errors.New("authority snapshot image SHA-256 mismatch")

var errWeightedSnapshotDomainApplied = errors.New("weighted authority snapshot domain watermarks differ from its journal")

// AuthoritySnapshotImage is one stable application cut and its opaque native
// domain images. It contains no ordinary consensus membership, role, readiness,
// activation, or leader state. A fenced image carries only the narrowly scoped
// destination engine and control-record proof needed to retain the durable
// migration stop; those fields never authorize writes to a destination.
// SourceNodeID, SourceIncarnation, and SourceEpoch are provenance for this cut.
type AuthoritySnapshotImage struct {
	AuthorityVersion  int
	ClusterID         string
	SourceNodeID      string
	SourceIncarnation string
	SourceEpoch       uint64
	Last              uint64
	Committed         uint64
	Applied           uint64
	HeadHash          string
	DomainApplied     map[string]uint64
	Journal           []Entry
	Domains           []SnapshotDomain
	// Fence and FenceControl are present together when the source cut was
	// captured after a replicated migration fence. Older v1 images omit both.
	// The control marker binds the fence to the consensus log record that made
	// it durable, so restore can retain the fence without compacting away its
	// replay proof.
	Fence        *MigrationFence       `json:"fence,omitempty"`
	FenceControl *SnapshotFenceControl `json:"fence_control,omitempty"`
	// DeletionFence is the replicated publication-freeze record active at this
	// cut. It is independent of the migration fence and only present in v4+.
	DeletionFence *DeletionFence `json:"deletion_fence,omitempty"`
	// ServingDrains is the exact set of active per-member serving drains at
	// this cut. It is only present in v5 and may not be empty there.
	ServingDrains map[string]*ServingDrain `json:"serving_drains,omitempty"`
}

// SnapshotFenceControl is the validated, engine-neutral form of the durable
// migration control marker. It is metadata only: restore still validates the
// destination engine and never grants leadership or write admission.
type SnapshotFenceControl struct {
	Format        string   `json:"format"`
	Version       uint32   `json:"version"`
	Engine        EngineID `json:"engine"`
	EngineVersion uint32   `json:"engine_version"`
	Operation     string   `json:"operation"`
	MigrationID   string   `json:"migration_id"`
	FenceSHA256   string   `json:"fence_sha256,omitempty"`
	// Evidence is the canonical owner-barrier proof captured in the same
	// consensus entry as the fence and hold. It is absent for installs without a
	// hold and for older v1 control markers.
	Evidence      json.RawMessage `json:"evidence,omitempty"`
	Index         uint64          `json:"index"`
	Term          uint64          `json:"term"`
	PayloadSHA256 string          `json:"payload_sha256,omitempty"`
}

type snapshotDomainSection struct {
	Version  int    `json:"version"`
	Domain   string `json:"domain"`
	Applied  uint64 `json:"applied"`
	Length   int64  `json:"length"`
	Checksum string `json:"checksum"`
}

type snapshotImageHeader struct {
	Format            string                   `json:"format"`
	Version           int                      `json:"version"`
	AuthorityVersion  int                      `json:"authority_version"`
	ClusterID         string                   `json:"cluster_id"`
	SourceNodeID      string                   `json:"source_node_id"`
	SourceIncarnation string                   `json:"source_incarnation"`
	SourceEpoch       uint64                   `json:"source_epoch"`
	Last              uint64                   `json:"last"`
	Committed         uint64                   `json:"committed"`
	Applied           uint64                   `json:"applied"`
	HeadHash          string                   `json:"head_hash"`
	DomainApplied     map[string]uint64        `json:"domain_applied,omitempty"`
	JournalEntries    int64                    `json:"journal_entries"`
	JournalBytes      int64                    `json:"journal_bytes"`
	JournalChecksum   string                   `json:"journal_checksum"`
	Domains           []snapshotDomainSection  `json:"domains"`
	DomainBytes       int64                    `json:"domain_bytes"`
	Fence             *MigrationFence          `json:"fence,omitempty"`
	FenceControl      *SnapshotFenceControl    `json:"fence_control,omitempty"`
	DeletionFence     *DeletionFence           `json:"deletion_fence,omitempty"`
	ServingDrains     map[string]*ServingDrain `json:"serving_drains,omitempty"`
	Checksum          string                   `json:"checksum"`
}

type encodedAuthoritySnapshotImage struct {
	Image           AuthoritySnapshotImage
	JournalStream   []byte
	JournalEntries  int64
	JournalBytes    int64
	JournalChecksum string
	DomainStream    []byte
	Domains         []snapshotDomainSection
	DomainBytes     int64
}

func snapshotImageChecksum(header snapshotImageHeader) string {
	header.Checksum = ""
	body, _ := json.Marshal(header)
	sum := xxh3.Hash128(body).Bytes()
	return fmt.Sprintf("%x", sum[:])
}

func cloneDomainApplied(in map[string]uint64) map[string]uint64 {
	if in == nil {
		return nil
	}
	out := make(map[string]uint64, len(in))
	for domain, sequence := range in {
		out[domain] = sequence
	}
	return out
}

func cloneSnapshotEntries(in []Entry) []Entry {
	out := make([]Entry, len(in))
	for index, entry := range in {
		entry.Payload = append([]byte(nil), entry.Payload...)
		out[index] = entry
	}
	return out
}

func cloneSnapshotDomains(in []SnapshotDomain) []SnapshotDomain {
	out := make([]SnapshotDomain, len(in))
	for index, domain := range in {
		domain.Payload = append([]byte(nil), domain.Payload...)
		out[index] = domain
	}
	return out
}

// ValidateAuthoritySnapshotImage verifies all consensus-independent invariants
// of one stable Authority cut. Destination identity, retained-journal matching,
// consensus metadata, and native restore safety belong to their owning layers.
func ValidateAuthoritySnapshotImage(image AuthoritySnapshotImage) error {
	if image.AuthorityVersion != Version || image.ClusterID == "" || image.SourceNodeID == "" ||
		image.SourceIncarnation == "" || image.SourceEpoch == 0 {
		return errors.New("authority snapshot image requires complete source identity")
	}
	if image.Applied == 0 || image.Last != image.Applied || image.Committed != image.Applied {
		return errors.New("authority snapshot image requires a stable applied prefix")
	}
	if image.HeadHash == "" {
		return errors.New("authority snapshot image requires a head hash")
	}
	if err := validateSnapshotImageJournal(image); err != nil {
		return err
	}
	if err := validateSnapshotImageDomains(image); err != nil {
		return err
	}
	if err := validateSnapshotFence(image); err != nil {
		return err
	}
	if image.DeletionFence != nil {
		if err := image.DeletionFence.validate(); err != nil {
			return fmt.Errorf("authority snapshot deletion fence: %w", err)
		}
	}
	for node, drain := range image.ServingDrains {
		if drain == nil || drain.NodeID != node {
			return errors.New("authority snapshot serving drain key differs from its node")
		}
		if err := drain.validate(); err != nil {
			return fmt.Errorf("authority snapshot serving drain %q: %w", node, err)
		}
	}
	return nil
}

func validateSnapshotFence(image AuthoritySnapshotImage) error {
	if image.Fence == nil {
		if image.FenceControl != nil {
			return errors.New("authority snapshot fence control has no fence")
		}
		return nil
	}
	if err := image.Fence.validate(); err != nil {
		return fmt.Errorf("authority snapshot fence: %w", err)
	}
	fence := image.Fence
	if fence.Source.ClusterID != image.ClusterID || fence.Source.NodeID != image.SourceNodeID ||
		fence.Source.Incarnation != image.SourceIncarnation || fence.Source.Epoch != image.SourceEpoch ||
		fence.Source.Last != image.Last || fence.Source.Committed != image.Committed ||
		fence.Source.Applied != image.Applied || fence.Source.HeadHash != image.HeadHash {
		return errors.New("authority snapshot fence source differs from image cut")
	}
	control := image.FenceControl
	if control == nil {
		return errors.New("authority snapshot fence lacks its control marker")
	}
	if control.Format != migrationControlFormat || !validMigrationControlVersion(control.Version) ||
		control.Operation != migrationFenceCommandInstall || control.MigrationID != fence.MigrationID ||
		control.EngineVersion == 0 || control.Index == 0 || control.Term == 0 ||
		control.PayloadSHA256 == "" {
		return errors.New("authority snapshot fence control identity is invalid")
	}
	if len(control.Evidence) != 0 {
		if control.Version != migrationControlEvidenceVersion {
			return errors.New("authority snapshot fence control evidence has a v1 marker")
		}
		if fence.OperationToken == "" {
			return errors.New("authority snapshot fence control evidence lacks an operation hold")
		}
		if err := validateMigrationFenceEvidence(control.Evidence); err != nil {
			return fmt.Errorf("authority snapshot fence control evidence: %w", err)
		}
	} else if control.Version == migrationControlEvidenceVersion {
		return errors.New("authority snapshot fence evidence marker lacks owner evidence")
	}
	if err := validatePlayableEngine(consensusEngine{ID: control.Engine, Version: control.EngineVersion}); err != nil {
		return fmt.Errorf("authority snapshot fence control engine: %w", err)
	}
	owner := MigrationEngine{Engine: control.Engine, Version: control.EngineVersion}
	source := MigrationEngine{Engine: fence.Source.Engine, Version: fence.Source.EngineVersion}
	// Legacy fences used Destination for the local owner. New cross-engine
	// fences name the source as owner and retain Destination as target.
	if owner != source && owner != fence.Destination {
		return errors.New("authority snapshot fence control engine is neither source nor destination")
	}
	digest, err := migrationFenceDigest(*fence)
	if err != nil || control.FenceSHA256 != digest {
		return errors.New("authority snapshot fence control digest differs from fence")
	}
	if len(control.PayloadSHA256) != sha256.Size*2 {
		return errors.New("authority snapshot fence control payload digest is invalid")
	}
	if _, err := hex.DecodeString(control.PayloadSHA256); err != nil {
		return errors.New("authority snapshot fence control payload digest is invalid")
	}
	return nil
}

// validateWeightedSnapshotImage applies the frozen CPFSAUS1 consistency rule on
// top of neutral validation. A standalone image may carry an additional
// registered domain at Applied=0; the weighted wrapper historically required
// its Authority domain map, journal commit watermarks, and domain images to be
// one-to-one, so that compatibility surface remains stricter.
func validateWeightedSnapshotImage(image AuthoritySnapshotImage) error {
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		return err
	}
	watermarks, err := snapshotJournalWatermarks(image.Journal)
	if err != nil {
		return err
	}
	if len(watermarks) != len(image.DomainApplied) {
		return errWeightedSnapshotDomainApplied
	}
	for domain, sequence := range watermarks {
		if image.DomainApplied[domain] != sequence {
			return errWeightedSnapshotDomainApplied
		}
	}
	return nil
}

func snapshotJournalWatermarks(entries []Entry) (map[string]uint64, error) {
	watermarks := make(map[string]uint64)
	var decided uint64
	previous := ""
	for index, entry := range entries {
		sequence := uint64(index + 1)
		if entry.Sequence != sequence || entry.Epoch == 0 ||
			entry.Incarnation == "" || entry.Domain == "" || entry.Previous != previous ||
			entry.Hash != entryHash(entry) ||
			(entry.Decision != "" && entry.Decision != "commit" && entry.Decision != "abort") {
			return nil, errors.New("invalid authority snapshot journal entry identity")
		}
		if entry.Decision != "" {
			if entry.Sequence != decided+1 {
				return nil, errors.New("authority snapshot journal has a noncontiguous decision")
			}
			decided = entry.Sequence
		}
		if entry.Decision == "commit" {
			watermarks[entry.Domain] = entry.Sequence
		}
		previous = entry.Hash
	}
	if len(entries) > 0 && decided != uint64(len(entries)) {
		return nil, errors.New("authority snapshot journal does not end at a decision")
	}
	return watermarks, nil
}

func validateSnapshotImageJournal(image AuthoritySnapshotImage) error {
	if len(image.Journal) == 0 || uint64(len(image.Journal)) != image.Applied {
		return errors.New("authority snapshot image journal does not cover the applied prefix")
	}
	for _, entry := range image.Journal {
		if entry.Epoch > image.SourceEpoch {
			return errors.New("authority snapshot image journal epoch exceeds its source")
		}
	}
	watermarks, err := snapshotJournalWatermarks(image.Journal)
	if err != nil {
		return err
	}
	if image.Journal[len(image.Journal)-1].Hash != image.HeadHash {
		return errors.New("authority snapshot image journal head mismatch")
	}
	for domain, sequence := range watermarks {
		if image.DomainApplied[domain] != sequence {
			return errors.New("authority snapshot image domain watermarks differ from its journal")
		}
	}
	for domain, sequence := range image.DomainApplied {
		if sequence != 0 && watermarks[domain] != sequence {
			return errors.New("authority snapshot image domain watermarks differ from its journal")
		}
	}
	return nil
}

func validateSnapshotImageDomains(image AuthoritySnapshotImage) error {
	if len(image.Domains) == 0 || len(image.Domains) > snapshotImageMaxDomains {
		return errors.New("invalid authority snapshot image domain count")
	}
	domains := make(map[string]struct{}, len(image.Domains))
	previous := ""
	var total int64
	for _, domain := range image.Domains {
		if domain.Version != SnapshotDomainVersion || domain.Domain == "" || len(domain.Domain) > 128 ||
			(previous != "" && previous >= domain.Domain) {
			return errors.New("invalid authority snapshot image domain identity or order")
		}
		if domain.Applied != image.DomainApplied[domain.Domain] {
			return errors.New("authority snapshot image domain watermark mismatch")
		}
		if int64(len(domain.Payload)) > snapshotImageMaxDomainBytes-total {
			return errors.New("authority snapshot image domain payloads exceed limit")
		}
		total += int64(len(domain.Payload))
		domains[domain.Domain] = struct{}{}
		previous = domain.Domain
	}
	for domain, sequence := range image.DomainApplied {
		if sequence == 0 {
			continue
		}
		if _, ok := domains[domain]; !ok {
			return errors.New("authority snapshot image watermarks differ from its domain images")
		}
	}
	return nil
}

type snapshotJournalAccumulator struct {
	entries []Entry
	bytes   int64
	limit   int64
}

func (a *snapshotJournalAccumulator) add(entry Entry) ([]byte, error) {
	record, err := encodeLegacyCommand(entry)
	if err != nil {
		return nil, err
	}
	if len(record) == 0 || len(record) > snapshotImageMaxEntryBytes || int64(len(record)) > snapshotImageMaxDomainBytes {
		return nil, errors.New("authority snapshot journal entry exceeds size limit")
	}
	frameBytes := int64(snapshotImageEntryFrameMax + len(record))
	if a.limit <= 0 || a.bytes > a.limit-frameBytes {
		return nil, errors.New("authority snapshot journal exceeds size limit")
	}
	a.entries = append(a.entries, entry)
	a.bytes += frameBytes
	return record, nil
}

func encodeSnapshotJournal(entries []Entry) (int64, []byte, error) {
	accumulator := snapshotJournalAccumulator{entries: make([]Entry, 0, len(entries)), limit: MaxSnapshotBytes}
	for _, entry := range entries {
		if _, err := accumulator.add(entry); err != nil {
			return 0, nil, err
		}
	}
	body := bytes.Buffer{}
	body.Grow(int(accumulator.bytes))
	for _, entry := range accumulator.entries {
		record, err := encodeLegacyCommand(entry)
		if err != nil {
			return 0, nil, err
		}
		var frame [snapshotImageEntryFrameMax]byte
		binary.BigEndian.PutUint32(frame[:], uint32(len(record)))
		_, _ = body.Write(frame[:])
		_, _ = body.Write(record)
	}
	return int64(len(accumulator.entries)), body.Bytes(), nil
}

func decodeSnapshotJournal(stream []byte, count, size int64) ([]Entry, error) {
	if count <= 0 || size <= 0 || int64(len(stream)) != size ||
		count > int64(len(stream))/int64(snapshotImageEntryFrameMax+1) {
		return nil, errors.New("invalid authority snapshot journal size")
	}
	entries := make([]Entry, 0, min(count, 1<<20))
	var previous string
	offset := 0
	for index := int64(0); index < count; index++ {
		if len(stream)-offset < snapshotImageEntryFrameMax {
			return nil, errors.New("truncated authority snapshot journal frame")
		}
		length := int(binary.BigEndian.Uint32(stream[offset : offset+snapshotImageEntryFrameMax]))
		offset += snapshotImageEntryFrameMax
		if length == 0 || length > snapshotImageMaxEntryBytes || length > len(stream)-offset {
			return nil, errors.New("invalid authority snapshot journal frame length")
		}
		entry, err := decodeLegacyCommandEntry(stream[offset : offset+length])
		if err != nil {
			return nil, fmt.Errorf("authority snapshot journal frame: %w", err)
		}
		canonical, err := encodeLegacyCommand(entry)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(canonical, stream[offset:offset+length]) {
			return nil, errors.New("authority snapshot journal frame is not canonical raw Entry JSON")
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

func encodeSnapshotDomains(domains []SnapshotDomain) ([]snapshotDomainSection, []byte, error) {
	headers := make([]snapshotDomainSection, 0, len(domains))
	payloads := make([]byte, 0)
	previous := ""
	for _, domain := range domains {
		if domain.Version != SnapshotDomainVersion || domain.Domain == "" || len(domain.Domain) > 128 ||
			(previous != "" && previous >= domain.Domain) {
			return nil, nil, errors.New("invalid authority snapshot domain image identity or order")
		}
		if len(domain.Payload) > 0 && int64(len(domain.Payload)) > MaxSnapshotBytes-int64(len(payloads)) {
			return nil, nil, errors.New("authority snapshot exceeds size limit")
		}
		headers = append(headers, snapshotDomainSection{
			Version: domain.Version, Domain: domain.Domain, Applied: domain.Applied,
			Length: int64(len(domain.Payload)), Checksum: payloadChecksum(domain.Payload),
		})
		payloads = append(payloads, domain.Payload...)
		previous = domain.Domain
	}
	return headers, payloads, nil
}

func decodeSnapshotDomains(headers []snapshotDomainSection, stream []byte, total int64) ([]SnapshotDomain, error) {
	if len(headers) == 0 || len(headers) > snapshotImageMaxDomains || total < 0 || total > MaxSnapshotBytes {
		return nil, errors.New("invalid authority snapshot domain count or size")
	}
	offset := 0
	var expected int64
	var previous string
	domains := make([]SnapshotDomain, 0, len(headers))
	for _, item := range headers {
		if item.Version != SnapshotDomainVersion || item.Domain == "" || len(item.Domain) > 128 ||
			item.Length < 0 || item.Length > MaxSnapshotBytes || item.Checksum == "" ||
			(previous != "" && previous >= item.Domain) {
			return nil, errors.New("invalid authority snapshot domain header")
		}
		if item.Length > int64(len(stream)-offset) {
			return nil, errors.New("truncated authority snapshot domain payload")
		}
		expected += item.Length
		if expected > total {
			return nil, errors.New("authority snapshot domain bytes overflow")
		}
		body := stream[offset : offset+int(item.Length)]
		if payloadChecksum(body) != item.Checksum {
			return nil, fmt.Errorf("authority snapshot domain %q checksum mismatch", item.Domain)
		}
		domains = append(domains, SnapshotDomain{
			Version: item.Version, Domain: item.Domain, Applied: item.Applied,
			Payload: append([]byte(nil), body...),
		})
		offset += int(item.Length)
		previous = item.Domain
	}
	if expected != total || offset != len(stream) {
		return nil, errors.New("authority snapshot has trailing or missing domain bytes")
	}
	return domains, nil
}

func encodeAuthoritySnapshotImageSections(image AuthoritySnapshotImage) (encodedAuthoritySnapshotImage, error) {
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		return encodedAuthoritySnapshotImage{}, err
	}
	journalEntries, journalStream, err := encodeSnapshotJournal(image.Journal)
	if err != nil {
		return encodedAuthoritySnapshotImage{}, err
	}
	if journalEntries <= 0 || len(journalStream) == 0 {
		return encodedAuthoritySnapshotImage{}, errors.New("authority snapshot journal is empty")
	}
	domains, domainStream, err := encodeSnapshotDomains(image.Domains)
	if err != nil {
		return encodedAuthoritySnapshotImage{}, err
	}
	if int64(len(journalStream)) > MaxSnapshotBytes-int64(len(domainStream)) {
		return encodedAuthoritySnapshotImage{}, errors.New("authority snapshot journal and domains exceed size limit")
	}
	return encodedAuthoritySnapshotImage{
		Image: image, JournalStream: journalStream, JournalEntries: journalEntries,
		JournalBytes: int64(len(journalStream)), JournalChecksum: payloadChecksum(journalStream),
		DomainStream: domainStream, Domains: domains, DomainBytes: int64(len(domainStream)),
	}, nil
}

func snapshotImageHeaderFromSections(sections encodedAuthoritySnapshotImage) snapshotImageHeader {
	version := snapshotImageLegacyVersion
	if sections.Image.Fence != nil {
		version = snapshotImageFenceVersion
	}
	if sections.Image.FenceControl != nil && len(sections.Image.FenceControl.Evidence) != 0 {
		version = snapshotImageEvidenceVersion
	}
	if sections.Image.DeletionFence != nil {
		version = snapshotImageDeletionFenceVersion
	}
	if len(sections.Image.ServingDrains) != 0 {
		version = SnapshotImageVersion
	}
	return snapshotImageHeader{
		Format: SnapshotImageFormat, Version: version, AuthorityVersion: sections.Image.AuthorityVersion,
		ClusterID: sections.Image.ClusterID, SourceNodeID: sections.Image.SourceNodeID,
		SourceIncarnation: sections.Image.SourceIncarnation, SourceEpoch: sections.Image.SourceEpoch,
		Last: sections.Image.Last, Committed: sections.Image.Committed, Applied: sections.Image.Applied,
		HeadHash: sections.Image.HeadHash, DomainApplied: cloneDomainApplied(sections.Image.DomainApplied),
		JournalEntries: sections.JournalEntries, JournalBytes: sections.JournalBytes, JournalChecksum: sections.JournalChecksum,
		Domains: append([]snapshotDomainSection(nil), sections.Domains...), DomainBytes: sections.DomainBytes,
		Fence: cloneMigrationFence(sections.Image.Fence), FenceControl: cloneSnapshotFenceControl(sections.Image.FenceControl),
		DeletionFence: cloneDeletionFence(sections.Image.DeletionFence),
		ServingDrains: cloneServingDrains(sections.Image.ServingDrains),
	}
}

func cloneMigrationFence(in *MigrationFence) *MigrationFence {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}

func cloneSnapshotFenceControl(in *SnapshotFenceControl) *SnapshotFenceControl {
	if in == nil {
		return nil
	}
	out := *in
	if len(in.Evidence) != 0 {
		out.Evidence = append(json.RawMessage(nil), in.Evidence...)
	}
	return &out
}

func cloneDeletionFence(in *DeletionFence) *DeletionFence {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}

// snapshotFenceControlEqual compares the complete control marker, including
// the owner evidence bytes that encoding/json cannot compare structurally.
func snapshotFenceControlEqual(a, b *SnapshotFenceControl) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Format != b.Format || a.Version != b.Version || a.Engine != b.Engine ||
		a.EngineVersion != b.EngineVersion || a.Operation != b.Operation ||
		a.MigrationID != b.MigrationID || a.FenceSHA256 != b.FenceSHA256 ||
		a.Index != b.Index || a.Term != b.Term || a.PayloadSHA256 != b.PayloadSHA256 {
		return false
	}
	return bytes.Equal(a.Evidence, b.Evidence)
}

// EncodeAuthoritySnapshotImage writes a standalone engine-neutral image. The
// weighted CPFSAUS1 path does not embed this envelope; it uses the same neutral
// sections but keeps its frozen flat header and magic.
func EncodeAuthoritySnapshotImage(image AuthoritySnapshotImage) ([]byte, error) {
	sections, err := encodeAuthoritySnapshotImageSections(image)
	if err != nil {
		return nil, err
	}
	header := snapshotImageHeaderFromSections(sections)
	header.Checksum = snapshotImageChecksum(header)
	body, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	if len(body) == 0 || len(body) > snapshotImageHeaderMax {
		return nil, errors.New("authority snapshot image header exceeds limit")
	}
	if int64(12+len(body)+len(sections.JournalStream)+len(sections.DomainStream)) > MaxSnapshotBytes {
		return nil, errors.New("authority snapshot image exceeds size limit")
	}
	result := make([]byte, 12+len(body)+len(sections.JournalStream)+len(sections.DomainStream))
	copy(result[:8], snapshotImageMagic)
	binary.BigEndian.PutUint32(result[8:12], uint32(len(body)))
	copy(result[12:], body)
	copy(result[12+len(body):], sections.JournalStream)
	copy(result[12+len(body)+len(sections.JournalStream):], sections.DomainStream)
	return result, nil
}

func decodeSnapshotImageHeader(body []byte) (snapshotImageHeader, error) {
	var header snapshotImageHeader
	if _, err := inspectCommandJSONObject(body); err != nil {
		return header, fmt.Errorf("authority snapshot image header: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&header); err != nil {
		return header, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return header, fmt.Errorf("authority snapshot image header trailing data: %w", err)
	}
	canonical, err := json.Marshal(header)
	if err != nil {
		return header, err
	}
	if !bytes.Equal(canonical, body) {
		return header, errors.New("authority snapshot image header is not canonical JSON")
	}
	return header, nil
}

// DecodeAuthoritySnapshotImage validates and decodes one standalone neutral
// image. It does not compare the image with any local journal, destination
// identity, or consensus engine metadata.
func DecodeAuthoritySnapshotImage(payload []byte) (AuthoritySnapshotImage, error) {
	var zero AuthoritySnapshotImage
	if len(payload) > int(MaxSnapshotBytes) {
		return zero, errors.New("authority snapshot image exceeds size limit")
	}
	if len(payload) < 12 || string(payload[:8]) != snapshotImageMagic {
		return zero, errors.New("invalid authority snapshot image magic")
	}
	headerLength := binary.BigEndian.Uint32(payload[8:12])
	if headerLength == 0 || headerLength > snapshotImageHeaderMax || int64(12+headerLength) > MaxSnapshotBytes {
		return zero, errors.New("invalid authority snapshot image header length")
	}
	end := 12 + int(headerLength)
	if end > len(payload) {
		return zero, errors.New("truncated authority snapshot image header")
	}
	header, err := decodeSnapshotImageHeader(payload[12:end])
	if err != nil {
		return zero, err
	}
	if header.Format != SnapshotImageFormat || (header.Version != SnapshotImageVersion && header.Version != snapshotImageDeletionFenceVersion && header.Version != snapshotImageEvidenceVersion &&
		header.Version != snapshotImageFenceVersion && header.Version != snapshotImageLegacyVersion) ||
		header.Checksum == "" || header.Checksum != snapshotImageChecksum(header) {
		return zero, errors.New("unsupported or corrupt authority snapshot image header")
	}
	if header.Version != SnapshotImageVersion && len(header.ServingDrains) != 0 {
		return zero, errors.New("CPFSAIM1 below v5 carries unsupported serving drain metadata")
	}
	if header.Version == SnapshotImageVersion && len(header.ServingDrains) == 0 {
		return zero, errors.New("CPFSAIM1 v5 lacks serving drain metadata")
	}
	if header.Version != SnapshotImageVersion && header.Version != snapshotImageDeletionFenceVersion && header.DeletionFence != nil {
		return zero, errors.New("CPFSAIM1 below v4 carries unsupported deletion fence metadata")
	}
	if header.Version == snapshotImageDeletionFenceVersion && header.DeletionFence == nil {
		return zero, errors.New("CPFSAIM1 v4 lacks deletion fence metadata")
	}
	if header.Version == snapshotImageLegacyVersion && (header.Fence != nil || header.FenceControl != nil) {
		return zero, errors.New("CPFSAIM1 v1 carries unsupported migration fence metadata")
	}
	if header.Version == snapshotImageFenceVersion && header.Fence == nil {
		return zero, errors.New("CPFSAIM1 v2 lacks migration fence metadata")
	}
	if header.Version == snapshotImageFenceVersion && header.FenceControl != nil && len(header.FenceControl.Evidence) != 0 {
		return zero, errors.New("CPFSAIM1 v2 carries unsupported owner evidence")
	}
	if header.Version == snapshotImageEvidenceVersion && (header.Fence == nil || header.FenceControl == nil || len(header.FenceControl.Evidence) == 0) {
		return zero, errors.New("CPFSAIM1 v3 lacks migration fence owner evidence")
	}
	if (header.Version == SnapshotImageVersion || header.Version == snapshotImageDeletionFenceVersion) && header.Fence != nil && header.FenceControl == nil {
		return zero, errors.New("CPFSAIM1 v4+ migration fence lacks its control marker")
	}
	if len(header.Domains) == 0 || len(header.Domains) > snapshotImageMaxDomains ||
		header.JournalEntries <= 0 || header.JournalBytes <= 0 || header.JournalChecksum == "" ||
		header.DomainBytes < 0 || header.DomainBytes > MaxSnapshotBytes ||
		header.JournalBytes > MaxSnapshotBytes-header.DomainBytes {
		return zero, errors.New("invalid authority snapshot image section length")
	}
	offset := end
	if header.JournalBytes > int64(len(payload)-offset) {
		return zero, errors.New("truncated authority snapshot image journal")
	}
	journalStream := payload[offset : offset+int(header.JournalBytes)]
	if payloadChecksum(journalStream) != header.JournalChecksum {
		return zero, errors.New("authority snapshot image journal checksum mismatch")
	}
	journal, err := decodeSnapshotJournal(journalStream, header.JournalEntries, header.JournalBytes)
	if err != nil {
		return zero, err
	}
	offset += int(header.JournalBytes)
	if header.DomainBytes > int64(len(payload)-offset) {
		return zero, errors.New("truncated authority snapshot image domains")
	}
	domains, err := decodeSnapshotDomains(header.Domains, payload[offset:offset+int(header.DomainBytes)], header.DomainBytes)
	if err != nil {
		return zero, err
	}
	offset += int(header.DomainBytes)
	if offset != len(payload) {
		return zero, errors.New("authority snapshot image has trailing bytes")
	}
	image := AuthoritySnapshotImage{
		AuthorityVersion: header.AuthorityVersion, ClusterID: header.ClusterID, SourceNodeID: header.SourceNodeID,
		SourceIncarnation: header.SourceIncarnation, SourceEpoch: header.SourceEpoch,
		Last: header.Last, Committed: header.Committed, Applied: header.Applied, HeadHash: header.HeadHash,
		DomainApplied: cloneDomainApplied(header.DomainApplied), Journal: journal, Domains: domains,
		Fence: cloneMigrationFence(header.Fence), FenceControl: cloneSnapshotFenceControl(header.FenceControl),
		DeletionFence: cloneDeletionFence(header.DeletionFence),
		ServingDrains: cloneServingDrains(header.ServingDrains),
	}
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		return zero, err
	}
	if header.Version == snapshotImageLegacyVersion || header.Version == snapshotImageFenceVersion ||
		header.Version == snapshotImageEvidenceVersion || header.Version == snapshotImageDeletionFenceVersion ||
		header.Version == SnapshotImageVersion {
		canonical, err := EncodeAuthoritySnapshotImage(image)
		if err != nil {
			return zero, err
		}
		if !bytes.Equal(canonical, payload) {
			return zero, errors.New("authority snapshot image is not in canonical wire form")
		}
	}
	return image, nil
}

// AuthoritySnapshotImageSHA256 returns the lowercase SHA-256 of complete image
// bytes. Callers can persist it as an expectation for transport integrity and
// golden comparison. It is not a signature or proof of source exclusivity.
func AuthoritySnapshotImageSHA256(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// VerifyAuthoritySnapshotImageSHA256 checks an exact lowercase 64-hex image
// digest before decoding. Matching bytes and expectation are idempotent; a
// mismatched or malformed expectation is explicitly rejected. This function
// holds no cross-call state and therefore cannot detect a separately published
// divergent image with the same source identity.
func VerifyAuthoritySnapshotImageSHA256(payload []byte, expected string) (AuthoritySnapshotImage, error) {
	if len(expected) != sha256.Size*2 {
		return AuthoritySnapshotImage{}, fmt.Errorf("%w: expected SHA-256 must be 64 lowercase hex characters", ErrSnapshotImageDigestMismatch)
	}
	raw, err := hex.DecodeString(expected)
	if err != nil || hex.EncodeToString(raw) != expected {
		return AuthoritySnapshotImage{}, fmt.Errorf("%w: expected SHA-256 must be 64 lowercase hex characters", ErrSnapshotImageDigestMismatch)
	}
	actual := AuthoritySnapshotImageSHA256(payload)
	if actual != expected {
		return AuthoritySnapshotImage{}, fmt.Errorf("%w: expected %s, got %s", ErrSnapshotImageDigestMismatch, expected, actual)
	}
	return DecodeAuthoritySnapshotImage(payload)
}
