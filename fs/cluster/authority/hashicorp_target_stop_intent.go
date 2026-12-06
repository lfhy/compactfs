package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"
	"unicode/utf8"
)

const (
	hashicorpTargetStopIntentFormat   = "compactfs-hashicorp-target-stop-intent"
	hashicorpTargetStopIntentVersion  = uint32(1)
	hashicorpTargetStopIntentPhase    = "stop_requested"
	hashicorpTargetStopIntentFile     = "hashicorp-target-stop-intent.json"
	maxHashicorpTargetStopIntentBytes = int64(16 << 10)
)

// HashiCorpTargetStopIntent is the durable, caller-owned request for a
// target member to stop before an Authority rollout. It binds the request to
// the exact target manifest and fence; it does not prove that the process has
// stopped, that Run returned, or that a post-stop inventory was collected.
type HashiCorpTargetStopIntent struct {
	Format             string `json:"format"`
	FormatVersion      uint32 `json:"format_version"`
	Phase              string `json:"phase"`
	RolloutMigrationID string `json:"rollout_migration_id"`
	TargetMigrationID  string `json:"target_migration_id"`
	TargetDigest       string `json:"target_digest"`
	FenceSHA256        string `json:"fence_sha256"`
	ClusterID          string `json:"cluster_id"`
	GroupID            string `json:"group_id"`
	Generation         uint64 `json:"generation"`
	Epoch              uint64 `json:"epoch"`
	NodeID             string `json:"node_id"`
	PeerNodeID         string `json:"peer_node_id"`
	Incarnation        string `json:"incarnation"`
	RequestedAt        string `json:"requested_at"`
}

// HashiCorpTargetStopIntentPath returns the reserved marker path under one
// materialized target member root.
func HashiCorpTargetStopIntentPath(directory string) string {
	return filepath.Join(directory, hashicorpTargetStopIntentFile)
}

// BuildHashiCorpTargetStopIntent binds a stop request to one member in a
// validated target manifest. rolloutMigrationID identifies the coordinator
// operation; fenceSHA256 identifies the immutable source fence held for it.
func BuildHashiCorpTargetStopIntent(target HashiCorpTargetManifest, rolloutMigrationID, fenceSHA256, memberID string, now time.Time) (HashiCorpTargetStopIntent, error) {
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return HashiCorpTargetStopIntent{}, err
	}
	if !migrationIDPattern.MatchString(rolloutMigrationID) {
		return HashiCorpTargetStopIntent{}, fmt.Errorf("%w: invalid rollout migration id %q", ErrMigrationMismatch, rolloutMigrationID)
	}
	if !isLowerHex(fenceSHA256, sha256.Size*2) {
		return HashiCorpTargetStopIntent{}, fmt.Errorf("%w: invalid stop fence digest", ErrMigrationMismatch)
	}
	var member HashiCorpTargetMember
	found := false
	for _, candidate := range target.Members {
		if candidate.NodeID == memberID {
			member = candidate
			found = true
			break
		}
	}
	if !found {
		return HashiCorpTargetStopIntent{}, fmt.Errorf("%w: target has no member %q", ErrMigrationMismatch, memberID)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	intent := HashiCorpTargetStopIntent{
		Format: hashicorpTargetStopIntentFormat, FormatVersion: hashicorpTargetStopIntentVersion,
		Phase: hashicorpTargetStopIntentPhase, RolloutMigrationID: rolloutMigrationID,
		TargetMigrationID: target.MigrationID, TargetDigest: target.TargetDigest,
		FenceSHA256: fenceSHA256, ClusterID: target.ClusterID, GroupID: target.GroupID,
		Generation: target.Generation, Epoch: target.Epoch, NodeID: member.NodeID,
		PeerNodeID: member.PeerNodeID, Incarnation: member.Incarnation,
		RequestedAt: now.UTC().Format(time.RFC3339),
	}
	if err := validateHashiCorpTargetStopIntent(intent); err != nil {
		return HashiCorpTargetStopIntent{}, err
	}
	return intent, nil
}

// MarshalHashiCorpTargetStopIntent returns the canonical JSON bytes for a
// validated intent.
func MarshalHashiCorpTargetStopIntent(intent HashiCorpTargetStopIntent) ([]byte, error) {
	if err := validateHashiCorpTargetStopIntent(intent); err != nil {
		return nil, err
	}
	return json.Marshal(intent)
}

// HashiCorpTargetStopIntentSHA256 returns the digest of the canonical marker
// bytes. It is an identity check for the intent, not a stop completion proof.
func HashiCorpTargetStopIntentSHA256(intent HashiCorpTargetStopIntent) (string, error) {
	raw, err := MarshalHashiCorpTargetStopIntent(intent)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// PublishHashiCorpTargetStopIntent publishes one marker with no-replace
// semantics. Exact retries are idempotent; a changed request is a migration
// fork. The file and containing directory are synced before returning.
func PublishHashiCorpTargetStopIntent(directory string, intent HashiCorpTargetStopIntent) error {
	raw, err := MarshalHashiCorpTargetStopIntent(intent)
	if err != nil {
		return err
	}
	path, err := normalizeHashiCorpInventoryPath(HashiCorpTargetStopIntentPath(directory))
	if err != nil {
		return err
	}
	return publishHashiCorpPreStartFile(path, raw, maxHashicorpTargetStopIntentBytes, func(got []byte) error {
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	})
}

// LoadHashiCorpTargetStopIntent reads and strictly validates one canonical
// marker. Unknown/duplicate fields, trailing JSON, symlinks and noncanonical
// bytes are rejected.
func LoadHashiCorpTargetStopIntent(path string) (HashiCorpTargetStopIntent, error) {
	intent, _, err := loadHashiCorpTargetStopIntentCanonical(path)
	return intent, err
}

// loadHashiCorpTargetStopIntentWithDigest reads and strictly validates one
// canonical marker, retaining the exact bytes used for the canonical check and
// hashing those bytes once. Callers that need the marker identity after a
// durable read can use SHA256 directly instead of marshaling the decoded
// structure a second time.
func loadHashiCorpTargetStopIntentWithDigest(path string) (HashiCorpTargetStopIntent, []byte, string, error) {
	intent, raw, err := loadHashiCorpTargetStopIntentCanonical(path)
	if err != nil {
		return intent, nil, "", err
	}
	sum := sha256.Sum256(raw)
	return intent, raw, hex.EncodeToString(sum[:]), nil
}

// loadHashiCorpTargetStopIntentCanonical reads and strictly validates one
// canonical marker, retaining the exact bytes used for the canonical check.
func loadHashiCorpTargetStopIntentCanonical(path string) (HashiCorpTargetStopIntent, []byte, error) {
	var intent HashiCorpTargetStopIntent
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return intent, nil, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxHashicorpTargetStopIntentBytes)
	if err != nil {
		return intent, nil, err
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return intent, nil, fmt.Errorf("%w: target stop intent: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&intent); err != nil {
		return intent, nil, fmt.Errorf("%w: decode target stop intent: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return intent, nil, fmt.Errorf("%w: target stop intent has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(intent)
	if err != nil || !bytes.Equal(raw, canonical) {
		return intent, nil, fmt.Errorf("%w: target stop intent is not canonical JSON", ErrMigrationMismatch)
	}
	if err := validateHashiCorpTargetStopIntent(intent); err != nil {
		return intent, nil, err
	}
	return intent, raw, nil
}

// InspectHashiCorpTargetStopIntent verifies that a persisted marker still
// names the supplied target member, rollout and fence. It is read-only and
// does not inspect process state or claim the member stopped.
func InspectHashiCorpTargetStopIntent(path string, target HashiCorpTargetManifest, rolloutMigrationID, fenceSHA256, memberID string) (HashiCorpTargetStopIntent, error) {
	intent, err := LoadHashiCorpTargetStopIntent(path)
	if err != nil {
		return HashiCorpTargetStopIntent{}, err
	}
	if err := ValidateHashiCorpTargetManifest(target); err != nil {
		return HashiCorpTargetStopIntent{}, err
	}
	if !migrationIDPattern.MatchString(rolloutMigrationID) || !isLowerHex(fenceSHA256, sha256.Size*2) {
		return HashiCorpTargetStopIntent{}, fmt.Errorf("%w: invalid expected target stop binding", ErrMigrationMismatch)
	}
	var member HashiCorpTargetMember
	found := false
	for _, candidate := range target.Members {
		if candidate.NodeID == memberID {
			member, found = candidate, true
			break
		}
	}
	if !found {
		return HashiCorpTargetStopIntent{}, fmt.Errorf("%w: target has no expected member %q", ErrMigrationMismatch, memberID)
	}
	if intent.RolloutMigrationID != rolloutMigrationID || intent.FenceSHA256 != fenceSHA256 ||
		intent.TargetMigrationID != target.MigrationID || intent.TargetDigest != target.TargetDigest ||
		intent.ClusterID != target.ClusterID || intent.GroupID != target.GroupID ||
		intent.Generation != target.Generation || intent.Epoch != target.Epoch ||
		intent.NodeID != member.NodeID || intent.PeerNodeID != member.PeerNodeID ||
		intent.Incarnation != member.Incarnation {
		return HashiCorpTargetStopIntent{}, fmt.Errorf("%w: target stop intent binding differs", ErrMigrationMismatch)
	}
	return intent, nil
}

func validateHashiCorpTargetStopIntent(intent HashiCorpTargetStopIntent) error {
	if intent.Format != hashicorpTargetStopIntentFormat || intent.FormatVersion != hashicorpTargetStopIntentVersion || intent.Phase != hashicorpTargetStopIntentPhase {
		return fmt.Errorf("%w: unsupported HashiCorp target stop intent", ErrMigrationMismatch)
	}
	if !migrationIDPattern.MatchString(intent.RolloutMigrationID) || !migrationIDPattern.MatchString(intent.TargetMigrationID) {
		return fmt.Errorf("%w: invalid target stop intent migration identity", ErrMigrationMismatch)
	}
	if !isLowerHex(intent.TargetDigest, sha256.Size*2) || !isLowerHex(intent.FenceSHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid target stop intent digest", ErrMigrationMismatch)
	}
	if intent.ClusterID == "" || intent.GroupID == "" || intent.Generation == 0 || intent.Epoch == 0 || intent.NodeID == "" || intent.PeerNodeID == "" || intent.Incarnation == "" {
		return fmt.Errorf("%w: incomplete target stop intent identity", ErrMigrationMismatch)
	}
	for label, value := range map[string]string{
		"cluster": intent.ClusterID, "group": intent.GroupID,
		"node": intent.NodeID, "peer": intent.PeerNodeID, "incarnation": intent.Incarnation,
	} {
		if !utf8.ValidString(value) {
			return fmt.Errorf("%w: invalid UTF-8 in target stop %s identity", ErrMigrationMismatch, label)
		}
	}
	requested, err := time.Parse(time.RFC3339, intent.RequestedAt)
	if err != nil || requested.UTC().Format(time.RFC3339) != intent.RequestedAt {
		return fmt.Errorf("%w: invalid target stop intent timestamp", ErrMigrationMismatch)
	}
	return nil
}
