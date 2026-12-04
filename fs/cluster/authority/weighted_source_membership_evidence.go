package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
)

const (
	weightedSourceMembershipEvidenceFormat       = "compactfs-weighted-source-membership"
	weightedSourceMembershipEvidenceVersion      = uint32(1)
	weightedSourceMembershipEvidenceGroupVersion = uint32(2)
	maxWeightedSourceMembershipEvidenceBytes     = int64(64 << 10)
)

// WeightedSourceMembershipEvidence is a portable description of the fixed
// weighted-Raft configuration at one Authority migration cut. It is kept
// separate from v1 MigrationFence and AuthorityMigrationManifest so those
// existing records remain byte-compatible. The evidence is configuration
// identity only; ValidateWeightedSourceMembershipEvidenceAtSource additionally
// binds it to the durable source hard state and fence.
type WeightedSourceMembershipEvidence struct {
	Format        string `json:"format"`
	FormatVersion uint32 `json:"format_version"`
	MigrationID   string `json:"migration_id"`
	SourceDigest  string `json:"source_digest"`
	SourceFenceID string `json:"source_fence_id"`
	ClusterID     string `json:"cluster_id"`
	// RaftGroupID is explicit only in v2. Its omission preserves v1 bytes
	// and v1 continues to require group identity equal to product cluster.
	RaftGroupID string        `json:"raft_group_id,omitempty"`
	NodeID      string        `json:"node_id"`
	ConfigHash  string        `json:"config_hash"`
	Members     []raft.Member `json:"members"`
	CreatedAt   string        `json:"created_at"`
}

// ValidateWeightedSourceMembershipEvidence validates the canonical evidence
// identity, sorted fixed-member set and weighted quorum rules. It does not
// read the source directory and cannot prove a fresh quorum by itself.
func ValidateWeightedSourceMembershipEvidence(authority AuthorityMigrationManifest, evidence WeightedSourceMembershipEvidence) error {
	if err := authority.validate(); err != nil {
		return err
	}
	if authority.Source.Engine != EngineWeightedRaft {
		return fmt.Errorf("%w: source membership evidence requires weighted Raft", ErrMigrationMismatch)
	}
	if evidence.Format != weightedSourceMembershipEvidenceFormat {
		return fmt.Errorf("%w: unsupported weighted source membership evidence", ErrMigrationMismatch)
	}
	groupID := evidence.ClusterID
	switch evidence.FormatVersion {
	case weightedSourceMembershipEvidenceVersion:
		if evidence.RaftGroupID != "" {
			return fmt.Errorf("%w: v1 weighted source membership cannot carry a Raft group", ErrMigrationMismatch)
		}
	case weightedSourceMembershipEvidenceGroupVersion:
		if evidence.RaftGroupID == "" {
			return fmt.Errorf("%w: v2 weighted source membership requires its Raft group", ErrMigrationMismatch)
		}
		groupID = evidence.RaftGroupID
	default:
		return fmt.Errorf("%w: unsupported weighted source membership evidence version", ErrMigrationMismatch)
	}
	if evidence.MigrationID != authority.MigrationID || evidence.SourceDigest != authority.SourceDigest ||
		!migrationIDPattern.MatchString(evidence.SourceFenceID) || evidence.ClusterID != authority.Source.ClusterID ||
		evidence.NodeID != authority.Source.NodeID || !isLowerHex(evidence.ConfigHash, 32) {
		return fmt.Errorf("%w: weighted source membership evidence identity differs from Authority manifest", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, evidence.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != evidence.CreatedAt {
		return fmt.Errorf("%w: invalid weighted source membership evidence timestamp", ErrMigrationMismatch)
	}
	if len(evidence.Members) == 0 {
		return fmt.Errorf("%w: weighted source membership evidence has no members", ErrMigrationMismatch)
	}
	previous := ""
	seen := make(map[string]struct{}, len(evidence.Members))
	var total uint64
	local, eligible := false, false
	for _, member := range evidence.Members {
		if member.ID == "" || (previous != "" && member.ID <= previous) {
			return fmt.Errorf("%w: weighted source members must be sorted and non-empty", ErrMigrationMismatch)
		}
		if _, ok := seen[member.ID]; ok {
			return fmt.Errorf("%w: duplicate weighted source member %q", ErrMigrationMismatch, member.ID)
		}
		seen[member.ID] = struct{}{}
		if math.MaxUint64-total < member.Weight {
			return fmt.Errorf("%w: weighted source quorum sum overflows", ErrMigrationMismatch)
		}
		total += member.Weight
		local = local || member.ID == evidence.NodeID
		eligible = eligible || (member.Weight > 0 && member.Priority > 0)
		previous = member.ID
	}
	if !local || total == 0 || !eligible {
		return fmt.Errorf("%w: weighted source configuration needs local voter and eligible candidate", ErrMigrationMismatch)
	}
	if err := raft.ValidateConfigHash(groupID, evidence.Members, evidence.ConfigHash); err != nil {
		return fmt.Errorf("%w: %v", ErrMigrationMismatch, err)
	}
	return nil
}

// ValidateWeightedSourceMembershipEvidenceAtSource performs the offline
// source binding. It rereads the durable fence and weighted hard state; no
// Node is opened and no source or evidence file is modified.
func ValidateWeightedSourceMembershipEvidenceAtSource(sourceDirectory string, authority AuthorityMigrationManifest, evidence WeightedSourceMembershipEvidence) error {
	if err := ValidateWeightedSourceMembershipEvidence(authority, evidence); err != nil {
		return err
	}
	fence, err := ReadMigrationFence(sourceDirectory, evidence.SourceFenceID)
	if err != nil {
		return err
	}
	if fence.MigrationID != evidence.SourceFenceID {
		return fmt.Errorf("%w: source fence id differs from membership evidence", ErrMigrationMismatch)
	}
	if err := ValidateHashiCorpAuthoritySeedSourceFence(fence, authority); err != nil {
		return err
	}
	durable, err := raft.InspectDurableConfig(filepath.Join(sourceDirectory, "raft"))
	if err != nil {
		return fmt.Errorf("%w: inspect source weighted Raft: %v", ErrMigrationMismatch, err)
	}
	groupID := evidence.ClusterID
	if evidence.FormatVersion == weightedSourceMembershipEvidenceGroupVersion {
		groupID = evidence.RaftGroupID
	}
	if durable.ClusterID != groupID || durable.NodeID != evidence.NodeID || durable.ConfigHash != evidence.ConfigHash {
		return fmt.Errorf("%w: source weighted hard-state identity differs from membership evidence", ErrMigrationMismatch)
	}
	return nil
}

// LoadWeightedSourceMembershipEvidence reads one canonical evidence sidecar.
// Loading is read-only and binds the sidecar to the supplied Authority
// manifest, but source durable state is checked only by the AtSource helper.
func LoadWeightedSourceMembershipEvidence(path string, authority AuthorityMigrationManifest) (WeightedSourceMembershipEvidence, error) {
	var evidence WeightedSourceMembershipEvidence
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return evidence, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxWeightedSourceMembershipEvidenceBytes)
	if err != nil {
		return evidence, fmt.Errorf("%w: read weighted source membership evidence: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return evidence, fmt.Errorf("%w: weighted source membership evidence: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&evidence); err != nil {
		return evidence, fmt.Errorf("%w: decode weighted source membership evidence: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return evidence, fmt.Errorf("%w: weighted source membership evidence has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(evidence)
	if err != nil || !bytes.Equal(raw, canonical) {
		return evidence, fmt.Errorf("%w: weighted source membership evidence is not canonical JSON", ErrMigrationMismatch)
	}
	if err := ValidateWeightedSourceMembershipEvidence(authority, evidence); err != nil {
		return evidence, err
	}
	return evidence, nil
}

// PublishWeightedSourceMembershipEvidence writes canonical evidence with
// no-replace semantics and directory fsync. A semantically identical retry is
// idempotent; a changed record is rejected as a migration fork.
func PublishWeightedSourceMembershipEvidence(path string, authority AuthorityMigrationManifest, evidence WeightedSourceMembershipEvidence) error {
	if err := ValidateWeightedSourceMembershipEvidence(authority, evidence); err != nil {
		return err
	}
	path, err := filepath.Abs(path)
	if err != nil || path == "." || path == string(filepath.Separator) {
		return fmt.Errorf("%w: invalid weighted source membership evidence path", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		return err
	}
	if info, statErr := os.Lstat(path); statErr == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: weighted source membership evidence is not a regular file", ErrMigrationMismatch)
		}
		got, readErr := readHashiCorpRegularFile(path, maxWeightedSourceMembershipEvidenceBytes)
		if readErr != nil {
			return fmt.Errorf("%w: read existing weighted source membership evidence: %v", ErrMigrationMismatch, readErr)
		}
		if bytes.Equal(got, raw) {
			return nil
		}
		existing, loadErr := LoadWeightedSourceMembershipEvidence(path, authority)
		if loadErr != nil {
			return loadErr
		}
		if bytes.Equal(weightedSourceMembershipEvidenceIdentity(existing), weightedSourceMembershipEvidenceIdentity(evidence)) {
			return nil
		}
		return ErrMigrationFork
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-weighted-membership-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Link(tmpName, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return PublishWeightedSourceMembershipEvidence(path, authority, evidence)
		}
		return fmt.Errorf("%w: publish weighted source membership evidence: %v", ErrMigrationMismatch, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}

func weightedSourceMembershipEvidenceIdentity(evidence WeightedSourceMembershipEvidence) []byte {
	evidence.CreatedAt = ""
	raw, _ := json.Marshal(evidence)
	return raw
}
