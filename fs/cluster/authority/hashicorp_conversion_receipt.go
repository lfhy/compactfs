package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/lfhy/compactfs/utils"
)

// AuthorityConversionReceipt is the offline bridge record for a non-empty
// weighted-to-HashiCorp conversion. It binds existing source/fence/image and
// native evidence to a complete static target set. The receipt is evidence
// only: it does not translate weighted Raft terms, indexes, or WAL bytes and
// it does not authorize Node.Start or serving.
type AuthorityConversionReceipt struct {
	Format                 string                      `json:"format"`
	FormatVersion          uint32                      `json:"format_version"`
	MigrationID            string                      `json:"migration_id"`
	AuthorityMigrationID   string                      `json:"authority_migration_id"`
	NativeMigrationID      string                      `json:"native_migration_id"`
	SourceCutDigest        string                      `json:"source_cut_digest"`
	SourceFenceID          string                      `json:"source_fence_id"`
	SourceFenceDigest      string                      `json:"source_fence_digest"`
	SourceMembershipDigest string                      `json:"source_membership_digest"`
	SourceConfigHash       string                      `json:"source_config_hash"`
	ImageSHA256            string                      `json:"image_sha256"`
	ImageBytes             int64                       `json:"image_bytes"`
	JournalEntries         uint64                      `json:"journal_entries"`
	JournalHeadHash        string                      `json:"journal_head_hash"`
	NativeManifestDigest   string                      `json:"native_manifest_digest"`
	NativeDomains          []AuthorityConversionDomain `json:"native_domains"`
	TargetDigest           string                      `json:"target_digest"`
	TargetGroupID          string                      `json:"target_group_id"`
	TargetGeneration       uint64                      `json:"target_generation"`
	TargetEpoch            uint64                      `json:"target_epoch"`
	TargetMembers          []HashiCorpTargetMember     `json:"target_members"`
	FreshAppliedIndex      uint64                      `json:"fresh_applied_index"`
	FreshAppliedTerm       uint64                      `json:"fresh_applied_term"`
	Phase                  string                      `json:"phase"`
	CreatedAt              string                      `json:"created_at"`
}

// AuthorityConversionDomain binds one native participant's exact source
// watermark and file identity. The converter never opens or rewrites the
// participant here; its owner validates the native manifest and payload.
type AuthorityConversionDomain struct {
	Domain  string `json:"domain"`
	Applied uint64 `json:"applied"`
	Bytes   int64  `json:"bytes"`
	Mode    uint32 `json:"mode"`
	SHA256  string `json:"sha256"`
}

const (
	authorityConversionReceiptFormat   = "compactfs-hashicorp-authority-conversion"
	authorityConversionReceiptVersion  = uint32(1)
	maxAuthorityConversionReceiptBytes = int64(128 << 10)
	authorityConversionPhasePrepared   = "prepared"
	authorityConversionReceiptFile     = "hashicorp-conversion-receipt.json"
	authorityConversionInventoryFile   = "hashicorp-conversion-inventory.json"
)

// AuthorityConversionReceiptPath returns the reserved receipt location in a
// destination Authority directory. Presence opts a materialized multi-member
// runtime into the stricter conversion evidence gate.
func AuthorityConversionReceiptPath(directory string) string {
	return filepath.Join(directory, authorityConversionReceiptFile)
}

// AuthorityConversionInventoryPath returns the complete post-materialization
// member inventory consumed by the conversion startup gate.
func AuthorityConversionInventoryPath(directory string) string {
	return filepath.Join(directory, authorityConversionInventoryFile)
}

// ValidateAuthorityConversionReceiptForTarget validates the receipt's strict
// schema and binds its destination fields to the published migration and
// target manifest. Source fence, membership, CPFSAIM1 and native bytes were
// validated offline when the receipt was created; startup does not reinterpret
// weighted WAL or recreate those inputs.
func ValidateAuthorityConversionReceiptForTarget(receipt AuthorityConversionReceipt, authority AuthorityMigrationManifest, target HashiCorpTargetManifest) error {
	if err := authority.validate(); err != nil {
		return err
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return err
	}
	if err := validateAuthorityConversionReceipt(receipt); err != nil {
		return err
	}
	if receipt.AuthorityMigrationID != authority.MigrationID || receipt.SourceCutDigest != authority.SourceDigest ||
		receipt.TargetDigest != target.TargetDigest || receipt.TargetGroupID != target.GroupID ||
		receipt.TargetGeneration != target.Generation || receipt.TargetEpoch != target.Epoch ||
		!sameConversionMembers(receipt.TargetMembers, target.Members) {
		return conversionMismatch("conversion receipt is not bound to target migration")
	}
	return nil
}

// NewAuthorityConversionReceipt constructs the only currently supported
// phase. It requires a non-empty source journal and at least one native
// participant; callers must supply evidence already captured under the
// durable source fence. No target bytes are created by this function.
func NewAuthorityConversionReceipt(
	authority AuthorityMigrationManifest,
	fence MigrationFence,
	membership WeightedSourceMembershipEvidence,
	artifact AuthoritySnapshotImageArtifact,
	image AuthoritySnapshotImage,
	nativeManifestDigest string,
	nativeDomains []AuthorityConversionDomain,
	target HashiCorpTargetManifest,
	now time.Time,
) (AuthorityConversionReceipt, error) {
	var receipt AuthorityConversionReceipt
	if err := validateAuthorityConversionInputs(authority, fence, membership, artifact, image, nativeManifestDigest, nativeDomains, target); err != nil {
		return receipt, err
	}
	receipt = AuthorityConversionReceipt{
		Format: authorityConversionReceiptFormat, FormatVersion: authorityConversionReceiptVersion,
		AuthorityMigrationID: authority.MigrationID, NativeMigrationID: fence.NativeMigrationID,
		SourceCutDigest: authority.SourceDigest, SourceFenceID: fence.MigrationID,
		SourceFenceDigest: authorityConversionDigest(fence), SourceMembershipDigest: authorityConversionDigest(membership),
		SourceConfigHash: membership.ConfigHash, ImageSHA256: artifact.ImageSHA256, ImageBytes: artifact.ImageBytes,
		JournalEntries: image.Applied, JournalHeadHash: image.HeadHash, NativeManifestDigest: nativeManifestDigest,
		NativeDomains: cloneConversionDomains(nativeDomains), TargetDigest: target.TargetDigest, TargetGroupID: target.GroupID,
		TargetGeneration: target.Generation, TargetEpoch: target.Epoch, TargetMembers: cloneConversionMembers(target.Members),
		FreshAppliedIndex: 1, FreshAppliedTerm: 1, Phase: authorityConversionPhasePrepared,
		CreatedAt: now.UTC().Format(time.RFC3339),
	}
	receipt.MigrationID = authorityConversionMigrationID(receipt)
	if err := validateAuthorityConversionReceipt(receipt); err != nil {
		return AuthorityConversionReceipt{}, err
	}
	return receipt, nil
}

// ValidateAuthorityConversionReceipt checks the receipt schema and binds it
// to the supplied, already-loaded evidence. It intentionally performs no
// source reads and no target materialization.
func ValidateAuthorityConversionReceipt(
	receipt AuthorityConversionReceipt,
	authority AuthorityMigrationManifest,
	fence MigrationFence,
	membership WeightedSourceMembershipEvidence,
	artifact AuthoritySnapshotImageArtifact,
	image AuthoritySnapshotImage,
	nativeManifestDigest string,
	nativeDomains []AuthorityConversionDomain,
	target HashiCorpTargetManifest,
) error {
	if err := validateAuthorityConversionInputs(authority, fence, membership, artifact, image, nativeManifestDigest, nativeDomains, target); err != nil {
		return err
	}
	if err := validateAuthorityConversionReceipt(receipt); err != nil {
		return err
	}
	if receipt.AuthorityMigrationID != authority.MigrationID || receipt.NativeMigrationID != fence.NativeMigrationID ||
		receipt.SourceCutDigest != authority.SourceDigest || receipt.SourceFenceID != fence.MigrationID ||
		receipt.SourceFenceDigest != authorityConversionDigest(fence) || receipt.SourceMembershipDigest != authorityConversionDigest(membership) ||
		receipt.SourceConfigHash != membership.ConfigHash {
		return conversionMismatch("source evidence digest or identity differs")
	}
	if receipt.ImageSHA256 != artifact.ImageSHA256 || receipt.ImageBytes != artifact.ImageBytes ||
		receipt.JournalEntries != image.Applied || receipt.JournalHeadHash != image.HeadHash {
		return conversionMismatch("snapshot image evidence differs")
	}
	if receipt.NativeManifestDigest != nativeManifestDigest || !sameConversionDomains(receipt.NativeDomains, nativeDomains) {
		return conversionMismatch("native evidence differs")
	}
	if receipt.TargetDigest != target.TargetDigest || receipt.TargetGroupID != target.GroupID ||
		receipt.TargetGeneration != target.Generation || receipt.TargetEpoch != target.Epoch ||
		!sameConversionMembers(receipt.TargetMembers, target.Members) {
		return conversionMismatch("target evidence differs")
	}
	return nil
}

// MarshalAuthorityConversionReceipt returns canonical JSON for a receipt.
func MarshalAuthorityConversionReceipt(receipt AuthorityConversionReceipt) ([]byte, error) {
	if err := validateAuthorityConversionReceipt(receipt); err != nil {
		return nil, err
	}
	return json.Marshal(receipt)
}

// LoadAuthorityConversionReceipt reads one strict canonical receipt.
func LoadAuthorityConversionReceipt(path string) (AuthorityConversionReceipt, error) {
	var receipt AuthorityConversionReceipt
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return receipt, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxAuthorityConversionReceiptBytes)
	if err != nil {
		return receipt, conversionMismatch("read receipt: %v", err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return receipt, conversionMismatch("duplicate receipt field: %v", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&receipt); err != nil {
		return receipt, conversionMismatch("decode receipt: %v", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return receipt, conversionMismatch("receipt has trailing data")
	}
	canonical, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(raw, canonical) {
		return receipt, conversionMismatch("receipt is not canonical JSON")
	}
	if err := validateAuthorityConversionReceipt(receipt); err != nil {
		return receipt, err
	}
	return receipt, nil
}

// PublishAuthorityConversionReceipt writes a canonical no-replace receipt.
// An exact retry is idempotent; a different existing receipt is rejected.
func PublishAuthorityConversionReceipt(path string, receipt AuthorityConversionReceipt) error {
	raw, err := MarshalAuthorityConversionReceipt(receipt)
	if err != nil {
		return err
	}
	path, err = filepath.Abs(path)
	if err != nil || path == "." || path == string(filepath.Separator) {
		return conversionMismatch("invalid receipt path")
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	if existing, statErr := os.Lstat(path); statErr == nil {
		if !existing.Mode().IsRegular() || existing.Mode()&os.ModeSymlink != 0 {
			return conversionMismatch("receipt path is not a regular file")
		}
		got, readErr := readHashiCorpRegularFile(path, maxAuthorityConversionReceiptBytes)
		if readErr != nil || !bytes.Equal(got, raw) {
			return conversionMismatch("receipt already has different bytes")
		}
		return nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-conversion-receipt-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err == nil {
		_, err = tmp.Write(raw)
	}
	if err == nil {
		err = tmp.Sync()
	}
	err = errors.Join(err, tmp.Close())
	if err != nil {
		return err
	}
	if err := os.Link(tmpName, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return PublishAuthorityConversionReceipt(path, receipt)
		}
		return conversionMismatch("publish receipt: %v", err)
	}
	return utils.SyncDir(filepath.Dir(path))
}

func validateAuthorityConversionInputs(
	authority AuthorityMigrationManifest,
	fence MigrationFence,
	membership WeightedSourceMembershipEvidence,
	artifact AuthoritySnapshotImageArtifact,
	image AuthoritySnapshotImage,
	nativeManifestDigest string,
	nativeDomains []AuthorityConversionDomain,
	target HashiCorpTargetManifest,
) error {
	if err := authority.validate(); err != nil {
		return err
	}
	if authority.Source.Engine != EngineWeightedRaft || authority.Destination != (MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1}) || authority.Source.Last == 0 {
		return conversionMismatch("conversion requires a non-empty weighted source and HashiCorp destination")
	}
	if err := fence.validate(); err != nil {
		return err
	}
	if fence.MigrationID == "" || fence.AuthorityMigrationID != authority.MigrationID || fence.Destination != authority.Destination || fence.Source != authority.Source {
		return conversionMismatch("source fence is not bound to Authority migration")
	}
	if err := ValidateWeightedSourceMembershipEvidence(authority, membership); err != nil {
		return err
	}
	if membership.SourceFenceID != fence.MigrationID {
		return conversionMismatch("weighted membership evidence is not bound to source fence")
	}
	if artifact.MigrationID != authority.MigrationID || artifact.SourceDigest != authority.SourceDigest || artifact.Destination != authority.Destination || artifact.ImageBytes <= 0 || !isLowerHex(artifact.ImageSHA256, 64) {
		return conversionMismatch("snapshot image artifact is not bound to source cut")
	}
	if err := ValidateAuthoritySnapshotImageAtMigrationCut(image, authority); err != nil {
		return err
	}
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil || int64(len(payload)) != artifact.ImageBytes || AuthoritySnapshotImageSHA256(payload) != artifact.ImageSHA256 {
		return conversionMismatch("snapshot image bytes or digest differ")
	}
	if !isLowerHex(nativeManifestDigest, 64) || len(nativeDomains) == 0 {
		return conversionMismatch("native conversion evidence is empty or malformed")
	}
	if err := validateConversionDomains(nativeDomains, image.DomainApplied); err != nil {
		return err
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return err
	}
	if len(target.Members) < 2 {
		return conversionMismatch("conversion target must contain a complete multi-member set")
	}
	return nil
}

func validateAuthorityConversionReceipt(receipt AuthorityConversionReceipt) error {
	if receipt.Format != authorityConversionReceiptFormat || receipt.FormatVersion != authorityConversionReceiptVersion ||
		!migrationIDPattern.MatchString(receipt.MigrationID) || !migrationIDPattern.MatchString(receipt.AuthorityMigrationID) ||
		!migrationIDPattern.MatchString(receipt.NativeMigrationID) || !migrationIDPattern.MatchString(receipt.SourceFenceID) {
		return conversionMismatch("unsupported receipt format or identity")
	}
	for label, value := range map[string]string{
		"source cut": receipt.SourceCutDigest, "source fence": receipt.SourceFenceDigest,
		"source membership": receipt.SourceMembershipDigest, "image": receipt.ImageSHA256,
		"native manifest": receipt.NativeManifestDigest, "target": receipt.TargetDigest,
	} {
		if !isLowerHex(value, 64) {
			return conversionMismatch("invalid %s digest", label)
		}
	}
	if !isLowerHex(receipt.SourceConfigHash, 32) || receipt.ImageBytes <= 0 || receipt.JournalEntries == 0 || !isMigrationHeadHash(receipt.JournalHeadHash) ||
		receipt.FreshAppliedIndex != 1 || receipt.FreshAppliedTerm != 1 || receipt.Phase != authorityConversionPhasePrepared ||
		receipt.TargetGroupID == "" || receipt.TargetGeneration == 0 || receipt.TargetEpoch == 0 {
		return conversionMismatch("invalid non-empty cut or fresh target anchor")
	}
	if len(receipt.NativeDomains) == 0 || len(receipt.TargetMembers) < 2 {
		return conversionMismatch("receipt has incomplete native or target member evidence")
	}
	if err := validateConversionDomains(receipt.NativeDomains, nil); err != nil {
		return err
	}
	if err := validateConversionMembers(receipt.TargetMembers, receipt.TargetEpoch); err != nil {
		return err
	}
	created, err := time.Parse(time.RFC3339, receipt.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != receipt.CreatedAt {
		return conversionMismatch("invalid created_at")
	}
	return nil
}

func validateConversionDomains(domains []AuthorityConversionDomain, imageWatermarks map[string]uint64) error {
	if imageWatermarks != nil && len(domains) != len(imageWatermarks) {
		return conversionMismatch("native domain set differs from CPFSAIM1")
	}
	previous := ""
	for _, domain := range domains {
		if domain.Domain == "" || (previous != "" && domain.Domain <= previous) || domain.Bytes < 0 || domain.Mode > 0o7777 || !isLowerHex(domain.SHA256, 64) {
			return conversionMismatch("invalid native domain evidence")
		}
		if imageWatermarks != nil {
			watermark, ok := imageWatermarks[domain.Domain]
			if !ok || watermark != domain.Applied {
				return conversionMismatch("native domain watermark differs from CPFSAIM1")
			}
		}
		previous = domain.Domain
	}
	return nil
}

func validateConversionMembers(members []HashiCorpTargetMember, epoch uint64) error {
	if !sort.SliceIsSorted(members, func(i, j int) bool { return members[i].NodeID < members[j].NodeID }) {
		return conversionMismatch("target members are not sorted")
	}
	seenNode, seenAddress, seenPeer := map[string]struct{}{}, map[string]struct{}{}, map[string]struct{}{}
	for _, member := range members {
		if member.NodeID == "" || member.Address == "" || member.PeerNodeID == "" || member.Incarnation == "" || member.Epoch != epoch || !isLowerHex(member.CertificateFingerprint, 64) {
			return conversionMismatch("invalid target member evidence")
		}
		if _, ok := seenNode[member.NodeID]; ok {
			return conversionMismatch("target members are duplicated")
		}
		if _, ok := seenAddress[member.Address]; ok {
			return conversionMismatch("target member addresses are duplicated")
		}
		if _, ok := seenPeer[member.PeerNodeID]; ok {
			return conversionMismatch("target peer identities are duplicated")
		}
		seenNode[member.NodeID], seenAddress[member.Address], seenPeer[member.PeerNodeID] = struct{}{}, struct{}{}, struct{}{}
	}
	return nil
}

func conversionMismatch(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrMigrationMismatch, fmt.Sprintf(format, args...))
}

func authorityConversionDigest(value any) string {
	raw, _ := json.Marshal(value)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func authorityConversionMigrationID(receipt AuthorityConversionReceipt) string {
	sum := sha256.Sum256([]byte(receipt.AuthorityMigrationID + "\x00" + receipt.SourceFenceID + "\x00" + receipt.TargetDigest + "\x00" + receipt.ImageSHA256))
	return hex.EncodeToString(sum[:16])
}

func cloneConversionDomains(in []AuthorityConversionDomain) []AuthorityConversionDomain {
	return append([]AuthorityConversionDomain(nil), in...)
}

func cloneConversionMembers(in []HashiCorpTargetMember) []HashiCorpTargetMember {
	return append([]HashiCorpTargetMember(nil), in...)
}

func sameConversionDomains(a, b []AuthorityConversionDomain) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sameConversionMembers(a, b []HashiCorpTargetMember) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
