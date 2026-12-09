package clusterruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const (
	hashicorpStartedRollbackPlanFormat  = "compactfs-hashicorp-started-rollback-plan"
	hashicorpStartedRollbackPlanVersion = uint32(1)
	maxHashiCorpStartedRollbackPlanSize = int64(256 << 10)
)

// HashiCorpStartedRollbackPlan is the explicit operator input for rolling back
// a migrated HashiCorp target whose live membership plan has more effective
// voters than the immutable version-1 target manifest. It carries the derived
// version-2 effective target plus the exact per-member runtime, quarantine and
// state directories. It is intentionally separate from the serving rollout
// configuration: the original target, conversion receipt and
// initialization-transition configuration digest remain immutable, while this
// artifact can only widen the rollback member set through a fully validated
// SourceTargetDigest plus live membership-plan binding.
//
// The plan is process-local operator input. Loading it never authorizes a
// target start, quorum, serving or cross-host operation.
type HashiCorpStartedRollbackPlan struct {
	Format             string `json:"format"`
	FormatVersion      uint32 `json:"format_version"`
	SourceTargetDigest string `json:"source_target_digest"`
	// MembershipPlanSHA256 is the SHA-256 of the canonical live membership
	// plan file bytes. The plan's semantic Digest is already bound through
	// the derived target, but a byte-exact file binding additionally makes a
	// same-revision rewrite or a non-canonical replacement fail closed before
	// every target stop, control copy or quarantine.
	MembershipPlanSHA256   string                     `json:"membership_plan_sha256"`
	Target                 cm.HashiCorpTargetManifest `json:"target"`
	DestinationDirectories map[string]string          `json:"destination_directories"`
	QuarantineDirectories  map[string]string          `json:"quarantine_directories"`
	StateDirectories       map[string]string          `json:"state_directories"`
	CreatedAt              string                     `json:"created_at"`
}

// BuildHashiCorpStartedRollbackPlan derives the effective rollback target from
// the immutable version-1 target and the exact live membership plan, then
// validates the operator-supplied per-member directories. It does not inspect
// live Raft state.
func BuildHashiCorpStartedRollbackPlan(source cm.HashiCorpTargetManifest, plan hashicorpraft.MembershipPlan,
	destinations, quarantines, states map[string]string, now time.Time) (HashiCorpStartedRollbackPlan, error) {
	if source.FormatVersion != 1 {
		return HashiCorpStartedRollbackPlan{}, fmt.Errorf("%w: started rollback plan source must be the immutable version 1 target", ErrMigrationRolloutState)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	target, err := cm.NewHashiCorpRollbackTargetManifest(source, plan, now)
	if err != nil {
		return HashiCorpStartedRollbackPlan{}, err
	}
	planSHA, err := HashiCorpMembershipPlanSHA256(plan)
	if err != nil {
		return HashiCorpStartedRollbackPlan{}, err
	}
	result := HashiCorpStartedRollbackPlan{
		Format: hashicorpStartedRollbackPlanFormat, FormatVersion: hashicorpStartedRollbackPlanVersion,
		SourceTargetDigest: source.TargetDigest, MembershipPlanSHA256: planSHA, Target: target,
		DestinationDirectories: cloneStringMap(destinations),
		QuarantineDirectories:  cloneStringMap(quarantines),
		StateDirectories:       cloneStringMap(states),
		CreatedAt:              target.CreatedAt,
	}
	if err := ValidateHashiCorpStartedRollbackPlan(result, source, plan); err != nil {
		return HashiCorpStartedRollbackPlan{}, err
	}
	return result, nil
}

// ValidateHashiCorpStartedRollbackPlan re-derives the effective target at the
// recorded timestamp and requires the exact source-target, membership-plan and
// directory bindings. Any missing, extra, overlapping or aliased member path
// fails closed.
func ValidateHashiCorpStartedRollbackPlan(value HashiCorpStartedRollbackPlan, source cm.HashiCorpTargetManifest, plan hashicorpraft.MembershipPlan) error {
	if value.Format != hashicorpStartedRollbackPlanFormat || value.FormatVersion != hashicorpStartedRollbackPlanVersion {
		return fmt.Errorf("%w: unsupported started rollback plan", ErrMigrationRolloutState)
	}
	if value.SourceTargetDigest != source.TargetDigest {
		return fmt.Errorf("%w: started rollback plan source target digest differs from the immutable target", ErrMigrationRolloutState)
	}
	planSHA, err := HashiCorpMembershipPlanSHA256(plan)
	if err != nil {
		return err
	}
	if value.MembershipPlanSHA256 != planSHA {
		return fmt.Errorf("%w: started rollback plan membership plan file digest differs from the live plan", ErrMigrationRolloutState)
	}
	if value.Target.MembershipPlanRevision != plan.Revision || value.Target.MembershipPlanDigest != plan.Digest {
		return fmt.Errorf("%w: started rollback plan target does not bind the live membership plan revision/digest", ErrMigrationRolloutState)
	}
	created, err := time.Parse(time.RFC3339, value.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != value.CreatedAt {
		return fmt.Errorf("%w: invalid started rollback plan timestamp", ErrMigrationRolloutState)
	}
	want, err := cm.NewHashiCorpRollbackTargetManifest(source, plan, created)
	if err != nil {
		return err
	}
	if want.TargetDigest != value.Target.TargetDigest {
		return fmt.Errorf("%w: started rollback target differs from the immutable target plus live plan", ErrMigrationRolloutState)
	}
	if err := cm.ValidateHashiCorpRollbackTargetManifest(value.Target, source, plan); err != nil {
		return err
	}
	return validateHashiCorpStartedRollbackPlanDirectories(value)
}

func validateHashiCorpStartedRollbackPlanDirectories(value HashiCorpStartedRollbackPlan) error {
	want := make(map[string]struct{}, len(value.Target.Members))
	for _, member := range value.Target.Members {
		want[member.NodeID] = struct{}{}
	}
	seenDestinations := make(map[string]string, len(value.DestinationDirectories))
	seenQuarantines := make(map[string]string, len(value.QuarantineDirectories))
	for name, paths := range map[string]map[string]string{
		"destination": value.DestinationDirectories,
		"quarantine":  value.QuarantineDirectories,
		"state":       value.StateDirectories,
	} {
		if len(paths) != len(want) {
			return fmt.Errorf("%w: started rollback %s map has %d entries, target has %d members", ErrMigrationRolloutState, name, len(paths), len(want))
		}
		for memberID := range want {
			directory, ok := paths[memberID]
			if !ok || strings.TrimSpace(directory) == "" {
				return fmt.Errorf("%w: started rollback %s map is missing member %q", ErrMigrationRolloutState, name, memberID)
			}
			if err := validateMigrationRolloutPath("started rollback "+name+" "+memberID, directory); err != nil {
				return err
			}
		}
		for memberID := range paths {
			if _, ok := want[memberID]; !ok {
				return fmt.Errorf("%w: started rollback %s map has unknown member %q", ErrMigrationRolloutState, name, memberID)
			}
		}
	}
	for _, member := range value.Target.Members {
		destination, err := filepath.Abs(value.DestinationDirectories[member.NodeID])
		if err != nil {
			return err
		}
		quarantine, err := filepath.Abs(value.QuarantineDirectories[member.NodeID])
		if err != nil {
			return err
		}
		state, err := filepath.Abs(value.StateDirectories[member.NodeID])
		if err != nil {
			return err
		}
		if state != filepath.Join(destination, cm.HashiCorpStateDirectoryName) {
			return fmt.Errorf("%w: started rollback state for %q must be exactly %s", ErrMigrationRolloutState, member.NodeID, filepath.Join(destination, cm.HashiCorpStateDirectoryName))
		}
		if pathsOverlapEither(destination, quarantine) {
			return fmt.Errorf("%w: started rollback destination and quarantine overlap for %q", ErrMigrationRolloutState, member.NodeID)
		}
		if previous, exists := seenDestinations[destination]; exists {
			return fmt.Errorf("%w: started rollback destinations alias for %q and %q", ErrMigrationRolloutState, previous, member.NodeID)
		}
		seenDestinations[destination] = member.NodeID
		if previous, exists := seenQuarantines[quarantine]; exists {
			return fmt.Errorf("%w: started rollback quarantines alias for %q and %q", ErrMigrationRolloutState, previous, member.NodeID)
		}
		seenQuarantines[quarantine] = member.NodeID
	}
	for leftID, left := range value.DestinationDirectories {
		for rightID, right := range value.QuarantineDirectories {
			if pathsOverlapEither(left, right) {
				return fmt.Errorf("%w: started rollback destination %q and quarantine %q overlap", ErrMigrationRolloutState, leftID, rightID)
			}
		}
	}
	return nil
}

// PublishHashiCorpStartedRollbackPlan writes one canonical plan with
// no-replace semantics. An exact retry is idempotent; any different plan is a
// fork.
func PublishHashiCorpStartedRollbackPlan(path string, value HashiCorpStartedRollbackPlan) error {
	if err := validateMigrationRolloutPath("started rollback plan", path); err != nil {
		return err
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if int64(len(raw)) > maxHashiCorpStartedRollbackPlanSize {
		return fmt.Errorf("%w: started rollback plan is too large", ErrMigrationRolloutState)
	}
	return publishMigrationInitializationTransitionFile(context.Background(), path, raw, maxHashiCorpStartedRollbackPlanSize)
}

// LoadHashiCorpStartedRollbackPlan reads one strict canonical plan and
// revalidates it against the supplied immutable target and live plan.
func LoadHashiCorpStartedRollbackPlan(path string, source cm.HashiCorpTargetManifest, plan hashicorpraft.MembershipPlan) (HashiCorpStartedRollbackPlan, error) {
	var value HashiCorpStartedRollbackPlan
	raw, err := os.ReadFile(path)
	if err != nil {
		return value, err
	}
	if int64(len(raw)) > maxHashiCorpStartedRollbackPlanSize {
		return value, fmt.Errorf("%w: started rollback plan is too large", ErrMigrationRolloutState)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return value, fmt.Errorf("%w: decode started rollback plan: %v", ErrMigrationRolloutState, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return value, fmt.Errorf("%w: started rollback plan has trailing data", ErrMigrationRolloutState)
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(raw, canonical) {
		return value, fmt.Errorf("%w: started rollback plan is not canonical JSON", ErrMigrationRolloutState)
	}
	if err := ValidateHashiCorpStartedRollbackPlan(value, source, plan); err != nil {
		return value, err
	}
	return value, nil
}

// HashiCorpStartedRollbackPlanSHA256 returns the digest of the canonical plan
// for evidence and cross-process binding.
func HashiCorpStartedRollbackPlanSHA256(value HashiCorpStartedRollbackPlan) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// HashiCorpMembershipPlanSHA256 hashes the canonical bytes of a membership
// plan. LoadMembershipPlanFile already rejects non-canonical files, so this
// equals the exact on-disk file digest for every accepted live plan.
func HashiCorpMembershipPlanSHA256(plan hashicorpraft.MembershipPlan) (string, error) {
	raw, err := json.Marshal(plan)
	if err != nil {
		return "", fmt.Errorf("%w: encode live membership plan: %v", ErrMigrationRolloutState, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// HashiCorpMembershipPlanFileSHA256 hashes the exact bytes of a live
// membership plan file. The started-rollback binders compare this digest with
// the one recorded in the operator plan before any lifecycle action.
func HashiCorpMembershipPlanFileSHA256(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: live membership plan is not a regular file: %v", ErrMigrationRolloutState, err)
	}
	if info.Size() <= 0 || info.Size() > 4<<20 {
		return "", fmt.Errorf("%w: live membership plan has invalid size %d", ErrMigrationRolloutState, info.Size())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// MemberIDs returns the sorted effective member set.
func (p HashiCorpStartedRollbackPlan) MemberIDs() []string {
	ids := make([]string, 0, len(p.Target.Members))
	for _, member := range p.Target.Members {
		ids = append(ids, member.NodeID)
	}
	sort.Strings(ids)
	return ids
}
