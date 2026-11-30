package authority

// This file contains the durable activation hold used by a fresh HashiCorp
// first-start rollout. The hold is a local, canonical marker in each Authority
// runtime root; the activation loop blocks while it is present and only
// proceeds after a matching no-replace release marker is published.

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
	"time"

	"github.com/lfhy/compactfs/utils"
)

const (
	hashicorpFirstStartActivationHoldFormat    = "compactfs-hashicorp-first-start-activation-hold"
	hashicorpFirstStartActivationReleaseFormat = "compactfs-hashicorp-first-start-activation-release"
	hashicorpFirstStartActivationVersion       = uint32(1)
	hashicorpFirstStartActivationHoldFile      = "hashicorp-first-start-activation-hold.json"
	hashicorpFirstStartActivationReleaseFile   = "hashicorp-first-start-activation-release.json"
	maxHashicorpFirstStartActivationBytes      = int64(16 << 10)
)

// HashiCorpFirstStartActivationHold binds a local runtime hold to one rollout
// and first-start bundle. It is a gate only; it does not authorize serving.
type HashiCorpFirstStartActivationHold struct {
	Format               string `json:"format"`
	FormatVersion        uint32 `json:"format_version"`
	RolloutMigrationID   string `json:"rollout_migration_id"`
	AuthorityMigrationID string `json:"authority_migration_id"`
	TargetMigrationID    string `json:"target_migration_id"`
	TargetDigest         string `json:"target_digest"`
	BundleSHA256         string `json:"bundle_sha256"`
	SeedInventorySHA256  string `json:"seed_inventory_sha256"`
	CreatedAt            string `json:"created_at"`
}

// HashiCorpFirstStartActivationRelease is the explicit durable transition
// that allows a matching hold to be cleared by the runtime activation loop.
type HashiCorpFirstStartActivationRelease struct {
	Format                   string `json:"format"`
	FormatVersion            uint32 `json:"format_version"`
	RolloutMigrationID       string `json:"rollout_migration_id"`
	HoldSHA256               string `json:"hold_sha256"`
	CompletedInventorySHA256 string `json:"completed_inventory_sha256"`
	ReleasedAt               string `json:"released_at"`
}

func HashiCorpFirstStartActivationHoldPath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartActivationHoldFile)
}

func HashiCorpFirstStartActivationReleasePath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartActivationReleaseFile)
}

func BuildHashiCorpFirstStartActivationHold(rolloutMigrationID string, authority AuthorityMigrationManifest, target HashiCorpTargetManifest, bundleSHA256, seedInventorySHA256 string, now time.Time) (HashiCorpFirstStartActivationHold, error) {
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return HashiCorpFirstStartActivationHold{}, err
	}
	if !migrationIDPattern.MatchString(rolloutMigrationID) || !isLowerHex(bundleSHA256, sha256.Size*2) || !isLowerHex(seedInventorySHA256, sha256.Size*2) {
		return HashiCorpFirstStartActivationHold{}, fmt.Errorf("%w: invalid first-start activation hold identity", ErrMigrationMismatch)
	}
	hold := HashiCorpFirstStartActivationHold{
		Format: hashicorpFirstStartActivationHoldFormat, FormatVersion: hashicorpFirstStartActivationVersion,
		RolloutMigrationID: rolloutMigrationID, AuthorityMigrationID: authority.MigrationID,
		TargetMigrationID: target.MigrationID, TargetDigest: target.TargetDigest, BundleSHA256: bundleSHA256,
		SeedInventorySHA256: seedInventorySHA256,
		CreatedAt:           now.UTC().Format(time.RFC3339),
	}
	if err := validateHashiCorpFirstStartActivationHold(hold); err != nil {
		return HashiCorpFirstStartActivationHold{}, err
	}
	return hold, nil
}

func HashiCorpFirstStartActivationHoldSHA256(hold HashiCorpFirstStartActivationHold) (string, error) {
	raw, err := MarshalHashiCorpFirstStartActivationHold(hold)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func MarshalHashiCorpFirstStartActivationHold(hold HashiCorpFirstStartActivationHold) ([]byte, error) {
	if err := validateHashiCorpFirstStartActivationHold(hold); err != nil {
		return nil, err
	}
	return json.Marshal(hold)
}

func PublishHashiCorpFirstStartActivationHold(directory string, hold HashiCorpFirstStartActivationHold) error {
	raw, err := MarshalHashiCorpFirstStartActivationHold(hold)
	if err != nil {
		return err
	}
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return err
	}
	return publishHashicorpFirstStartActivationFile(HashiCorpFirstStartActivationHoldPath(path), raw)
}

// PublishHashiCorpFirstStartActivationRelease publishes the explicit release
// for one existing hold. It is no-replace and exact-retry idempotent.
func PublishHashiCorpFirstStartActivationRelease(directory string, hold HashiCorpFirstStartActivationHold, completedInventorySHA256 string, releasedAt time.Time) error {
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return err
	}
	existing, err := LoadHashiCorpFirstStartActivationHold(path)
	if err != nil {
		return err
	}
	wantRaw, err := MarshalHashiCorpFirstStartActivationHold(hold)
	if err != nil {
		return err
	}
	gotRaw, err := MarshalHashiCorpFirstStartActivationHold(existing)
	if err != nil || !bytes.Equal(gotRaw, wantRaw) {
		return fmt.Errorf("%w: first-start activation hold differs before release", ErrMigrationMismatch)
	}
	holdDigest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return err
	}
	if !isLowerHex(completedInventorySHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid completed inventory digest for activation release", ErrMigrationMismatch)
	}
	release := HashiCorpFirstStartActivationRelease{
		Format: hashicorpFirstStartActivationReleaseFormat, FormatVersion: hashicorpFirstStartActivationVersion,
		RolloutMigrationID: hold.RolloutMigrationID, HoldSHA256: holdDigest, CompletedInventorySHA256: completedInventorySHA256,
		ReleasedAt: releasedAt.UTC().Format(time.RFC3339),
	}
	if err := validateHashiCorpFirstStartActivationRelease(release); err != nil {
		return err
	}
	raw, err := json.Marshal(release)
	if err != nil {
		return err
	}
	return publishHashicorpFirstStartActivationFile(HashiCorpFirstStartActivationReleasePath(path), raw)
}

// HashiCorpFirstStartActivationHeld reports whether this runtime must remain
// inactive. A malformed hold or release returns an error so callers fail
// closed rather than treating corrupt evidence as an open gate.
func HashiCorpFirstStartActivationHeld(directory string) (bool, error) {
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return false, err
	}
	holdInfo, err := os.Lstat(HashiCorpFirstStartActivationHoldPath(path))
	if errors.Is(err, os.ErrNotExist) {
		if _, releaseErr := os.Lstat(HashiCorpFirstStartActivationReleasePath(path)); releaseErr == nil {
			return false, fmt.Errorf("%w: first-start activation release exists without a hold", ErrMigrationMismatch)
		} else if !errors.Is(releaseErr, os.ErrNotExist) {
			return false, releaseErr
		}
		return false, nil
	}
	if err != nil || !holdInfo.Mode().IsRegular() || holdInfo.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("%w: first-start activation hold is not a regular file", ErrMigrationMismatch)
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(path)
	if err != nil {
		return false, err
	}
	release, releaseErr := loadHashiCorpFirstStartActivationRelease(path)
	if errors.Is(releaseErr, os.ErrNotExist) {
		return true, nil
	}
	if releaseErr != nil {
		return false, releaseErr
	}
	holdDigest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return false, err
	}
	if release.RolloutMigrationID != hold.RolloutMigrationID || release.HoldSHA256 != holdDigest {
		return false, fmt.Errorf("%w: first-start activation release does not match hold", ErrMigrationMismatch)
	}
	return false, nil
}

// HashiCorpFirstStartActivationReleased is the fail-closed check used by a
// runtime that started from an initializing seed. Absence of either marker is
// an uncompleted rollout, never ordinary compatibility.
func HashiCorpFirstStartActivationReleased(directory string) (bool, error) {
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return false, err
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(path)
	if err != nil {
		return false, err
	}
	release, err := loadHashiCorpFirstStartActivationRelease(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	holdDigest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return false, err
	}
	if release.RolloutMigrationID != hold.RolloutMigrationID || release.HoldSHA256 != holdDigest {
		return false, fmt.Errorf("%w: first-start activation release does not match hold", ErrMigrationMismatch)
	}
	return true, nil
}

func validateHashiCorpFirstStartActivationRuntime(a *Authority, directory string, verifySourceCut bool) error {
	hold, err := LoadHashiCorpFirstStartActivationHold(directory)
	if err != nil {
		return err
	}
	release, err := loadHashiCorpFirstStartActivationRelease(directory)
	if err != nil {
		return err
	}
	holdDigest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return err
	}
	if release.RolloutMigrationID != hold.RolloutMigrationID || release.HoldSHA256 != holdDigest {
		return fmt.Errorf("%w: first-start activation release does not match hold", ErrMigrationMismatch)
	}
	target, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory))
	if err != nil {
		return err
	}
	authorityManifest, exists, err := readAuthorityMigration(directory)
	if err != nil {
		return err
	}
	if !exists || authorityManifest.MigrationID != hold.AuthorityMigrationID || target.MigrationID != hold.TargetMigrationID || target.TargetDigest != hold.TargetDigest {
		return fmt.Errorf("%w: first-start activation identity differs from runtime manifests", ErrMigrationMismatch)
	}
	if err := a.validateHashiCorpConversionEvidenceWithCut(authorityManifest, target, verifySourceCut); err != nil {
		return err
	}
	inventory, err := LoadHashiCorpTargetStateInventory(AuthorityConversionInventoryPath(directory), target)
	if err != nil {
		return err
	}
	digest, err := HashiCorpTargetStateInventorySHA256(target, inventory)
	if err != nil {
		return err
	}
	if release.CompletedInventorySHA256 != digest {
		return fmt.Errorf("%w: first-start activation release inventory differs", ErrMigrationMismatch)
	}
	return nil
}

func validateHashiCorpFirstStartActivationHoldRuntime(directory string) error {
	hold, err := LoadHashiCorpFirstStartActivationHold(directory)
	if err != nil {
		return err
	}
	target, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory))
	if err != nil {
		return err
	}
	authorityManifest, exists, err := readAuthorityMigration(directory)
	if err != nil {
		return err
	}
	if !exists || authorityManifest.MigrationID != hold.AuthorityMigrationID || target.MigrationID != hold.TargetMigrationID || target.TargetDigest != hold.TargetDigest {
		return fmt.Errorf("%w: first-start activation hold differs from runtime manifests", ErrMigrationMismatch)
	}
	return nil
}

func hashicorpFirstStartBootstrapInitializing(directory string) (bool, error) {
	path := filepath.Join(directory, "bootstrap-state.json")
	raw, err := readHashiCorpRegularFile(path, maxHashicorpFirstStartActivationBytes)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return false, fmt.Errorf("%w: bootstrap marker: %v", ErrMigrationMismatch, err)
	}
	var marker struct {
		Engine              string `json:"engine"`
		FormatVersion       uint32 `json:"format_version"`
		ClusterID           string `json:"cluster_id"`
		NodeID              string `json:"node_id"`
		PeerNodeID          string `json:"peer_node_id,omitempty"`
		Incarnation         string `json:"incarnation,omitempty"`
		Epoch               uint64 `json:"epoch,omitempty"`
		GroupID             string `json:"group_id,omitempty"`
		Generation          uint64 `json:"generation,omitempty"`
		ConfigurationSHA256 string `json:"configuration_sha256,omitempty"`
		State               string `json:"state"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&marker); err != nil {
		return false, fmt.Errorf("%w: decode bootstrap marker: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("%w: bootstrap marker has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(marker)
	if err != nil || !bytes.Equal(raw, canonical) {
		return false, fmt.Errorf("%w: bootstrap marker is not canonical JSON", ErrMigrationMismatch)
	}
	if marker.State != "initializing" {
		return false, nil
	}
	// Existing development/bootstrap fixtures may legitimately start an
	// initializing single group without rollout evidence. The sidecar is the
	// durable marker that this directory belongs to the first-start rollout;
	// once it exists, a missing activation hold must fail closed.
	if _, err := os.Lstat(HashiCorpFirstStartRestorePath(directory)); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	return true, nil
}

func LoadHashiCorpFirstStartActivationHold(directory string) (HashiCorpFirstStartActivationHold, error) {
	var hold HashiCorpFirstStartActivationHold
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return hold, err
	}
	raw, err := readHashiCorpRegularFile(HashiCorpFirstStartActivationHoldPath(path), maxHashicorpFirstStartActivationBytes)
	if err != nil {
		return hold, fmt.Errorf("%w: read first-start activation hold: %v", ErrMigrationMismatch, err)
	}
	if err := decodeHashicorpFirstStartActivation(raw, &hold); err != nil {
		return hold, err
	}
	return hold, nil
}

func loadHashiCorpFirstStartActivationRelease(directory string) (HashiCorpFirstStartActivationRelease, error) {
	var release HashiCorpFirstStartActivationRelease
	raw, err := readHashiCorpRegularFile(HashiCorpFirstStartActivationReleasePath(directory), maxHashicorpFirstStartActivationBytes)
	if err != nil {
		return release, err
	}
	if err := decodeHashicorpFirstStartActivation(raw, &release); err != nil {
		return release, err
	}
	return release, nil
}

func decodeHashicorpFirstStartActivation(raw []byte, value any) error {
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return fmt.Errorf("%w: first-start activation marker: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return fmt.Errorf("%w: decode first-start activation marker: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: first-start activation marker has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(raw, canonical) {
		return fmt.Errorf("%w: first-start activation marker is not canonical JSON", ErrMigrationMismatch)
	}
	switch marker := value.(type) {
	case *HashiCorpFirstStartActivationHold:
		return validateHashiCorpFirstStartActivationHold(*marker)
	case *HashiCorpFirstStartActivationRelease:
		return validateHashiCorpFirstStartActivationRelease(*marker)
	default:
		return fmt.Errorf("%w: unknown first-start activation marker", ErrMigrationMismatch)
	}
}

func validateHashiCorpFirstStartActivationHold(hold HashiCorpFirstStartActivationHold) error {
	if hold.Format != hashicorpFirstStartActivationHoldFormat || hold.FormatVersion != hashicorpFirstStartActivationVersion ||
		!migrationIDPattern.MatchString(hold.RolloutMigrationID) || !migrationIDPattern.MatchString(hold.AuthorityMigrationID) ||
		!migrationIDPattern.MatchString(hold.TargetMigrationID) || !isLowerHex(hold.TargetDigest, sha256.Size*2) ||
		!isLowerHex(hold.BundleSHA256, sha256.Size*2) || !isLowerHex(hold.SeedInventorySHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid first-start activation hold", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, hold.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != hold.CreatedAt {
		return fmt.Errorf("%w: invalid first-start activation hold timestamp", ErrMigrationMismatch)
	}
	return nil
}

func validateHashiCorpFirstStartActivationRelease(release HashiCorpFirstStartActivationRelease) error {
	if release.Format != hashicorpFirstStartActivationReleaseFormat || release.FormatVersion != hashicorpFirstStartActivationVersion ||
		!migrationIDPattern.MatchString(release.RolloutMigrationID) || !isLowerHex(release.HoldSHA256, sha256.Size*2) || !isLowerHex(release.CompletedInventorySHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid first-start activation release", ErrMigrationMismatch)
	}
	released, err := time.Parse(time.RFC3339, release.ReleasedAt)
	if err != nil || released.UTC().Format(time.RFC3339) != release.ReleasedAt {
		return fmt.Errorf("%w: invalid first-start activation release timestamp", ErrMigrationMismatch)
	}
	return nil
}

func publishHashicorpFirstStartActivationFile(path string, raw []byte) error {
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: first-start activation marker is not a regular file", ErrMigrationMismatch)
		}
		got, readErr := readHashiCorpRegularFile(path, maxHashicorpFirstStartActivationBytes)
		if readErr != nil {
			return readErr
		}
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-first-start-activation-*")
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
			return publishHashicorpFirstStartActivationFile(path, raw)
		}
		return fmt.Errorf("%w: publish first-start activation marker: %v", ErrMigrationMismatch, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}
