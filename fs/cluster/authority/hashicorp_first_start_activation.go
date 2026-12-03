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
	hashicorpFirstStartActivationHoldFormat     = "compactfs-hashicorp-first-start-activation-hold"
	hashicorpFirstStartActivationReleaseFormat  = "compactfs-hashicorp-first-start-activation-release"
	hashicorpFirstStartActivationAttemptFormat  = "compactfs-hashicorp-first-start-activation-attempt"
	hashicorpFirstStartActivationCompleteFormat = "compactfs-hashicorp-first-start-activation-complete"
	hashicorpFirstStartActivationVersion        = uint32(1)
	hashicorpFirstStartServingActivationVersion = uint32(2)
	hashicorpFirstStartActivationHoldFile       = "hashicorp-first-start-activation-hold.json"
	hashicorpFirstStartActivationReleaseFile    = "hashicorp-first-start-activation-release.json"
	hashicorpFirstStartActivationAttemptFile    = "hashicorp-first-start-activation-attempt.json"
	hashicorpFirstStartActivationCompleteFile   = "hashicorp-first-start-activation-complete.json"
	maxHashicorpFirstStartActivationBytes       = int64(16 << 10)
)

// HashiCorpFirstStartActivationHold binds a local runtime hold to one rollout
// and first-start bundle. It is a gate only; it does not authorize serving.
type HashiCorpFirstStartActivationHold struct {
	Format                 string `json:"format"`
	FormatVersion          uint32 `json:"format_version"`
	RolloutMigrationID     string `json:"rollout_migration_id"`
	AuthorityMigrationID   string `json:"authority_migration_id"`
	TargetMigrationID      string `json:"target_migration_id"`
	TargetDigest           string `json:"target_digest"`
	BundleSHA256           string `json:"bundle_sha256"`
	SeedInventorySHA256    string `json:"seed_inventory_sha256"`
	CreatedAt              string `json:"created_at"`
	RequireServing         bool   `json:"require_serving,omitempty"`
	AuthorityService       string `json:"authority_service,omitempty"`
	ServingProtocolVersion uint32 `json:"serving_protocol_version,omitempty"`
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

// HashiCorpFirstStartActivationAttempt records that this local member reached
// the leader activation barrier. It is written before the callback, so a
// crash leaves a durable indication that the next open must recheck the live
// source cut before serving.
type HashiCorpFirstStartActivationAttempt struct {
	Format                   string `json:"format"`
	FormatVersion            uint32 `json:"format_version"`
	RolloutMigrationID       string `json:"rollout_migration_id"`
	HoldSHA256               string `json:"hold_sha256"`
	ReleaseSHA256            string `json:"release_sha256"`
	CompletedInventorySHA256 string `json:"completed_inventory_sha256"`
	AttemptedAt              string `json:"attempted_at"`
}

// HashiCorpFirstStartActivationComplete is written only after the first
// activation callback and its final leader barrier have succeeded.  The
// marker closes the crash window where Node.Start has already published a
// completed bootstrap marker, or an operator has published a release, but the
// serving callback has not yet become durable.  It is bound to the exact hold
// and release bytes and is never a serving token by itself.
type HashiCorpFirstStartActivationComplete struct {
	Format                   string `json:"format"`
	FormatVersion            uint32 `json:"format_version"`
	RolloutMigrationID       string `json:"rollout_migration_id"`
	HoldSHA256               string `json:"hold_sha256"`
	ReleaseSHA256            string `json:"release_sha256"`
	CompletedInventorySHA256 string `json:"completed_inventory_sha256"`
	ActivatedTerm            uint64 `json:"activated_term"`
	ActivatedAt              string `json:"activated_at"`
}

func HashiCorpFirstStartActivationHoldPath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartActivationHoldFile)
}

func HashiCorpFirstStartActivationReleasePath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartActivationReleaseFile)
}

func HashiCorpFirstStartActivationAttemptPath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartActivationAttemptFile)
}

func HashiCorpFirstStartActivationCompletePath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartActivationCompleteFile)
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

// BuildHashiCorpFirstStartActivationHoldWithServing explicitly opts a fresh
// rollout into the separate product serving gate. Legacy Build retains its
// version-1 canonical bytes. Release/attempt/complete remain version 1 and bind
// this anchor through its canonical SHA256.
func BuildHashiCorpFirstStartActivationHoldWithServing(rolloutMigrationID string, authority AuthorityMigrationManifest, target HashiCorpTargetManifest, bundleSHA256, seedInventorySHA256 string, now time.Time, authorityService string) (HashiCorpFirstStartActivationHold, error) {
	hold, err := BuildHashiCorpFirstStartActivationHold(rolloutMigrationID, authority, target, bundleSHA256, seedInventorySHA256, now)
	if err != nil {
		return HashiCorpFirstStartActivationHold{}, err
	}
	hold.FormatVersion = hashicorpFirstStartServingActivationVersion
	hold.RequireServing = true
	hold.AuthorityService = authorityService
	hold.ServingProtocolVersion = hashicorpFirstStartServingVersion
	if err := validateHashiCorpFirstStartActivationHold(hold); err != nil {
		return HashiCorpFirstStartActivationHold{}, err
	}
	return hold, nil
}

// BuildHashiCorpFirstStartActivationHoldWithServingHistory explicitly opts in
// to durable origin/authorization-intent history. Existing builders and their
// canonical bytes remain unchanged; this still does not authorize serving.
func BuildHashiCorpFirstStartActivationHoldWithServingHistory(rolloutMigrationID string, authority AuthorityMigrationManifest, target HashiCorpTargetManifest, bundleSHA256, seedInventorySHA256 string, now time.Time, authorityService string) (HashiCorpFirstStartActivationHold, error) {
	hold, err := BuildHashiCorpFirstStartActivationHoldWithServing(rolloutMigrationID, authority, target, bundleSHA256, seedInventorySHA256, now, authorityService)
	if err != nil {
		return HashiCorpFirstStartActivationHold{}, err
	}
	hold.ServingProtocolVersion = HashiCorpFirstStartServingHistoryProtocolVersion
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

func MarshalHashiCorpFirstStartActivationRelease(release HashiCorpFirstStartActivationRelease) ([]byte, error) {
	if err := validateHashiCorpFirstStartActivationRelease(release); err != nil {
		return nil, err
	}
	return json.Marshal(release)
}

func MarshalHashiCorpFirstStartActivationAttempt(attempt HashiCorpFirstStartActivationAttempt) ([]byte, error) {
	if err := validateHashiCorpFirstStartActivationAttempt(attempt); err != nil {
		return nil, err
	}
	return json.Marshal(attempt)
}

// PublishHashiCorpFirstStartActivationAttempt records the local pre-callback
// barrier. It is no-replace and exact-retry idempotent, just like the hold and
// release markers.
func PublishHashiCorpFirstStartActivationAttempt(directory string, attemptedAt time.Time) error {
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return err
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(path)
	if err != nil {
		return err
	}
	release, err := loadHashiCorpFirstStartActivationRelease(path)
	if err != nil {
		return err
	}
	holdDigest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return err
	}
	if release.RolloutMigrationID != hold.RolloutMigrationID || release.HoldSHA256 != holdDigest {
		return fmt.Errorf("%w: first-start activation release differs from hold", ErrMigrationMismatch)
	}
	releaseRaw, err := MarshalHashiCorpFirstStartActivationRelease(release)
	if err != nil {
		return err
	}
	releaseSum := sha256.Sum256(releaseRaw)
	attempt := HashiCorpFirstStartActivationAttempt{
		Format: hashicorpFirstStartActivationAttemptFormat, FormatVersion: hashicorpFirstStartActivationVersion,
		RolloutMigrationID: hold.RolloutMigrationID, HoldSHA256: holdDigest,
		ReleaseSHA256: hex.EncodeToString(releaseSum[:]), CompletedInventorySHA256: release.CompletedInventorySHA256,
		AttemptedAt: attemptedAt.UTC().Format(time.RFC3339),
	}
	raw, err := MarshalHashiCorpFirstStartActivationAttempt(attempt)
	if err != nil {
		return err
	}
	return publishHashicorpFirstStartActivationFile(HashiCorpFirstStartActivationAttemptPath(path), raw)
}

// HashiCorpFirstStartActivationCompleteSHA256 returns the canonical digest of
// a completion marker.  It is useful to bind future operator evidence without
// opening the consensus store.
func HashiCorpFirstStartActivationCompleteSHA256(complete HashiCorpFirstStartActivationComplete) (string, error) {
	raw, err := MarshalHashiCorpFirstStartActivationComplete(complete)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func MarshalHashiCorpFirstStartActivationComplete(complete HashiCorpFirstStartActivationComplete) ([]byte, error) {
	if err := validateHashiCorpFirstStartActivationComplete(complete); err != nil {
		return nil, err
	}
	return json.Marshal(complete)
}

// PublishHashiCorpFirstStartActivationComplete publishes the durable
// post-callback marker.  It loads and binds the current hold/release, making a
// release that predates completion safe to resume after a crash.
func PublishHashiCorpFirstStartActivationComplete(directory string, activatedTerm uint64, activatedAt time.Time) error {
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return err
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(path)
	if err != nil {
		return err
	}
	release, err := loadHashiCorpFirstStartActivationRelease(path)
	if err != nil {
		return err
	}
	holdDigest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return err
	}
	if release.RolloutMigrationID != hold.RolloutMigrationID || release.HoldSHA256 != holdDigest {
		return fmt.Errorf("%w: first-start activation release differs from hold", ErrMigrationMismatch)
	}
	releaseRaw, err := MarshalHashiCorpFirstStartActivationRelease(release)
	if err != nil {
		return err
	}
	releaseSum := sha256.Sum256(releaseRaw)
	complete := HashiCorpFirstStartActivationComplete{
		Format: hashicorpFirstStartActivationCompleteFormat, FormatVersion: hashicorpFirstStartActivationVersion,
		RolloutMigrationID: hold.RolloutMigrationID, HoldSHA256: holdDigest,
		ReleaseSHA256: hex.EncodeToString(releaseSum[:]), CompletedInventorySHA256: release.CompletedInventorySHA256,
		ActivatedTerm: activatedTerm, ActivatedAt: activatedAt.UTC().Format(time.RFC3339),
	}
	raw, err := MarshalHashiCorpFirstStartActivationComplete(complete)
	if err != nil {
		return err
	}
	return publishHashicorpFirstStartActivationFile(HashiCorpFirstStartActivationCompletePath(path), raw)
}

// HashiCorpFirstStartActivationCompleted verifies the durable completion
// marker against the current hold/release.  A missing marker means the
// first-start activation is still pending; malformed or drifted evidence
// fails closed.
func HashiCorpFirstStartActivationCompleted(directory string) (bool, error) {
	_, completed, err := loadValidatedHashiCorpFirstStartActivationComplete(directory)
	return completed, err
}

// Return the exact canonical record whose hold/release chain was validated.
// Callers that inspect its historical activation term must not reread a
// potentially different record after checking only a completion boolean.
func loadValidatedHashiCorpFirstStartActivationComplete(directory string) (HashiCorpFirstStartActivationComplete, bool, error) {
	var zero HashiCorpFirstStartActivationComplete
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return zero, false, err
	}
	if _, err := os.Lstat(HashiCorpFirstStartActivationCompletePath(path)); errors.Is(err, os.ErrNotExist) {
		return zero, false, nil
	} else if err != nil {
		return zero, false, err
	}
	complete, err := LoadHashiCorpFirstStartActivationComplete(HashiCorpFirstStartActivationCompletePath(path))
	if err != nil {
		return zero, false, err
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(path)
	if err != nil {
		return zero, false, err
	}
	release, err := loadHashiCorpFirstStartActivationRelease(path)
	if err != nil {
		return zero, false, err
	}
	holdDigest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return zero, false, err
	}
	if release.RolloutMigrationID != hold.RolloutMigrationID || release.HoldSHA256 != holdDigest {
		return zero, false, fmt.Errorf("%w: first-start activation release differs from hold", ErrMigrationMismatch)
	}
	releaseRaw, err := MarshalHashiCorpFirstStartActivationRelease(release)
	if err != nil {
		return zero, false, err
	}
	releaseSum := sha256.Sum256(releaseRaw)
	if complete.RolloutMigrationID != hold.RolloutMigrationID || complete.HoldSHA256 != holdDigest || complete.ReleaseSHA256 != hex.EncodeToString(releaseSum[:]) || complete.CompletedInventorySHA256 != release.CompletedInventorySHA256 {
		return zero, false, fmt.Errorf("%w: first-start activation completion differs from hold or release", ErrMigrationMismatch)
	}
	return complete, true, nil
}

// hashicorpFirstStartActivationAttempted validates the optional pre-callback
// marker and reports whether this member has crossed its activation barrier.
func hashicorpFirstStartActivationAttempted(directory string) (bool, error) {
	path, err := normalizeHashiCorpEvidenceDirectory(directory)
	if err != nil {
		return false, err
	}
	if _, err := os.Lstat(HashiCorpFirstStartActivationAttemptPath(path)); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	attempt, err := LoadHashiCorpFirstStartActivationAttempt(HashiCorpFirstStartActivationAttemptPath(path))
	if err != nil {
		return false, err
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(path)
	if err != nil {
		return false, err
	}
	release, err := loadHashiCorpFirstStartActivationRelease(path)
	if err != nil {
		return false, err
	}
	holdDigest, err := HashiCorpFirstStartActivationHoldSHA256(hold)
	if err != nil {
		return false, err
	}
	releaseRaw, err := MarshalHashiCorpFirstStartActivationRelease(release)
	if err != nil {
		return false, err
	}
	releaseSum := sha256.Sum256(releaseRaw)
	if attempt.RolloutMigrationID != hold.RolloutMigrationID || attempt.HoldSHA256 != holdDigest || attempt.ReleaseSHA256 != hex.EncodeToString(releaseSum[:]) || attempt.CompletedInventorySHA256 != release.CompletedInventorySHA256 {
		return false, fmt.Errorf("%w: first-start activation attempt differs from hold or release", ErrMigrationMismatch)
	}
	return true, nil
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

// hashicorpFirstStartActivationPending detects a durable first-start sidecar
// whose post-callback completion marker is absent.  It intentionally treats a
// completed bootstrap marker or an already-published release as pending: both
// can be durable before the activation callback's final barrier.
func hashicorpFirstStartActivationPending(directory string) (bool, error) {
	paths := []string{HashiCorpFirstStartRestorePath(directory), HashiCorpFirstStartActivationHoldPath(directory), HashiCorpFirstStartActivationReleasePath(directory), HashiCorpFirstStartActivationAttemptPath(directory), HashiCorpFirstStartActivationCompletePath(directory)}
	present := make([]bool, len(paths))
	for i, path := range paths {
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, err
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("%w: first-start activation marker %s is not a regular file", ErrMigrationMismatch, filepath.Base(path))
		}
		present[i] = true
	}
	if !present[0] {
		for _, marker := range present[1:] {
			if marker {
				return false, fmt.Errorf("%w: first-start activation marker exists without restore sidecar", ErrMigrationMismatch)
			}
		}
		return false, nil
	}
	if present[3] {
		if _, err := hashicorpFirstStartActivationAttempted(directory); err != nil {
			return false, err
		}
	}
	completed, err := HashiCorpFirstStartActivationCompleted(directory)
	if err != nil {
		return false, err
	}
	return !completed, nil
}

// validateHashiCorpFirstStartRestoreRuntime binds the per-member sidecar to
// the evidence that this runtime is about to open.  The bundle preflight
// already validates the complete seed inventory offline; this startup check
// repeats the local identity and receipt/seed digest bindings so a copied or
// edited sidecar cannot turn presence of the marker into activation evidence.
func (a *Authority) validateHashiCorpFirstStartRestoreRuntime() error {
	path := HashiCorpFirstStartRestorePath(a.cfg.Directory)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	sidecar, err := LoadHashiCorpFirstStartRestore(path)
	if err != nil {
		return err
	}
	authorityManifest, exists, err := readAuthorityMigration(a.cfg.Directory)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: first-start restore sidecar has no Authority migration", ErrMigrationMismatch)
	}
	target, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(a.cfg.Directory))
	if err != nil {
		return err
	}
	hold, err := LoadHashiCorpFirstStartActivationHold(a.cfg.Directory)
	if err != nil {
		return err
	}
	if sidecar.AuthorityMigrationID != authorityManifest.MigrationID ||
		sidecar.TargetMigrationID != target.MigrationID || sidecar.TargetDigest != target.TargetDigest ||
		sidecar.NodeID != a.cfg.NodeID || sidecar.SeedInventorySHA256 != hold.SeedInventorySHA256 {
		return fmt.Errorf("%w: first-start restore sidecar identity differs from runtime", ErrMigrationMismatch)
	}
	if initializing, err := hashicorpFirstStartBootstrapInitializing(a.cfg.Directory); err != nil {
		return err
	} else if initializing {
		var member HashiCorpTargetMember
		found := false
		for _, candidate := range target.Members {
			if candidate.NodeID == a.cfg.NodeID {
				member, found = candidate, true
				break
			}
		}
		if !found {
			return fmt.Errorf("%w: first-start restore sidecar member %q is absent from target", ErrMigrationMismatch, a.cfg.NodeID)
		}
		record, inspectErr := inspectHashiCorpAuthoritySeedMember(target, member, filepath.Join(a.cfg.Directory, hashicorpStateDirName))
		if inspectErr != nil {
			return fmt.Errorf("%w: inspect initializing seed state: %v", ErrMigrationMismatch, inspectErr)
		}
		if record.StateSHA256 != sidecar.SeedStateSHA256 {
			return fmt.Errorf("%w: initializing seed state digest differs from restore sidecar", ErrMigrationMismatch)
		}
	}
	receiptPath := AuthorityConversionReceiptPath(a.cfg.Directory)
	if _, err := os.Lstat(receiptPath); errors.Is(err, os.ErrNotExist) {
		// The receipt may remain in the rollout coordinator's offline root while
		// the member is held.  The rollout preflight already checked this sidecar
		// against that receipt; when a local copy is present, bind it again below.
		completed, completeErr := HashiCorpFirstStartActivationCompleted(a.cfg.Directory)
		if completeErr != nil {
			return completeErr
		}
		if completed {
			return fmt.Errorf("%w: completed first-start activation has no conversion receipt", ErrMigrationMismatch)
		}
		return nil
	} else if err != nil {
		return err
	}
	receipt, err := LoadAuthorityConversionReceipt(receiptPath)
	if err != nil {
		return fmt.Errorf("%w: first-start restore sidecar receipt is unavailable: %v", ErrMigrationMismatch, err)
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authorityManifest, target); err != nil {
		return fmt.Errorf("%w: first-start restore sidecar receipt is not bound to runtime: %v", ErrMigrationMismatch, err)
	}
	receiptDigest, err := AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		return err
	}
	if sidecar.ReceiptSHA256 != receiptDigest {
		return fmt.Errorf("%w: first-start restore sidecar receipt digest differs from runtime", ErrMigrationMismatch)
	}
	return nil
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

// hashicorpFirstStartActivationVerifyCut applies the one-time source-cut
// rule to a local leader attempt. A member that has not crossed its barrier
// may be a follower catching up after another member's post-cut write; in
// that case only the static conversion evidence is checked. A prior attempt
// always forces a cut readback so a crash cannot silently turn into serving.
func hashicorpFirstStartActivationVerifyCut(a *Authority, directory string, status Status) (bool, error) {
	attempted, err := hashicorpFirstStartActivationAttempted(directory)
	if err != nil {
		return false, err
	}
	if attempted {
		return true, nil
	}
	if _, err := os.Lstat(AuthorityConversionReceiptPath(directory)); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	receipt, err := LoadAuthorityConversionReceipt(AuthorityConversionReceiptPath(directory))
	if err != nil {
		return false, err
	}
	if status.Last <= receipt.JournalEntries {
		return true, nil
	}
	// A follower may open after another member has already committed a
	// post-cut entry. Only a complete, applied prefix proves that the local
	// member can use static evidence; a pending or partially applied tail must
	// still take the strict source-cut path.
	if status.Committed > receipt.JournalEntries && status.Last == status.Committed && status.Applied == status.Committed && !status.Pending {
		if err := a.validateHashiCorpConversionPrefix(status, receipt); err != nil {
			return false, err
		}
		return false, nil
	}
	return true, nil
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
	// The runtime root owns the sidecar; the bootstrap marker lives under the
	// nested HashiCorp state directory.
	path := filepath.Join(directory, hashicorpStateDirName, "bootstrap-state.json")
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

func LoadHashiCorpFirstStartActivationAttempt(path string) (HashiCorpFirstStartActivationAttempt, error) {
	var attempt HashiCorpFirstStartActivationAttempt
	raw, err := readHashiCorpRegularFile(path, maxHashicorpFirstStartActivationBytes)
	if err != nil {
		return attempt, fmt.Errorf("%w: read first-start activation attempt: %v", ErrMigrationMismatch, err)
	}
	if err := decodeHashicorpFirstStartActivation(raw, &attempt); err != nil {
		return attempt, err
	}
	return attempt, nil
}

func LoadHashiCorpFirstStartActivationComplete(path string) (HashiCorpFirstStartActivationComplete, error) {
	var complete HashiCorpFirstStartActivationComplete
	raw, err := readHashiCorpRegularFile(path, maxHashicorpFirstStartActivationBytes)
	if err != nil {
		return complete, fmt.Errorf("%w: read first-start activation completion: %v", ErrMigrationMismatch, err)
	}
	if err := decodeHashicorpFirstStartActivation(raw, &complete); err != nil {
		return complete, err
	}
	return complete, nil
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
	case *HashiCorpFirstStartActivationAttempt:
		return validateHashiCorpFirstStartActivationAttempt(*marker)
	case *HashiCorpFirstStartActivationComplete:
		return validateHashiCorpFirstStartActivationComplete(*marker)
	default:
		return fmt.Errorf("%w: unknown first-start activation marker", ErrMigrationMismatch)
	}
}

func validateHashiCorpFirstStartActivationHold(hold HashiCorpFirstStartActivationHold) error {
	if hold.Format != hashicorpFirstStartActivationHoldFormat || (hold.FormatVersion != hashicorpFirstStartActivationVersion && hold.FormatVersion != hashicorpFirstStartServingActivationVersion) ||
		!migrationIDPattern.MatchString(hold.RolloutMigrationID) || !migrationIDPattern.MatchString(hold.AuthorityMigrationID) ||
		!migrationIDPattern.MatchString(hold.TargetMigrationID) || !isLowerHex(hold.TargetDigest, sha256.Size*2) ||
		!isLowerHex(hold.BundleSHA256, sha256.Size*2) || !isLowerHex(hold.SeedInventorySHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid first-start activation hold", ErrMigrationMismatch)
	}
	if hold.FormatVersion == hashicorpFirstStartActivationVersion {
		if hold.RequireServing || hold.AuthorityService != "" || hold.ServingProtocolVersion != 0 {
			return fmt.Errorf("%w: legacy activation hold carries serving fields", ErrMigrationMismatch)
		}
	} else if !hold.RequireServing || !validFirstStartAuthorityService(hold.AuthorityService) || (hold.ServingProtocolVersion != hashicorpFirstStartServingVersion && hold.ServingProtocolVersion != HashiCorpFirstStartServingHistoryProtocolVersion) {
		return fmt.Errorf("%w: invalid serving activation hold protocol/scope", ErrMigrationMismatch)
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

func validateHashiCorpFirstStartActivationAttempt(attempt HashiCorpFirstStartActivationAttempt) error {
	if attempt.Format != hashicorpFirstStartActivationAttemptFormat || attempt.FormatVersion != hashicorpFirstStartActivationVersion ||
		!migrationIDPattern.MatchString(attempt.RolloutMigrationID) || !isLowerHex(attempt.HoldSHA256, sha256.Size*2) ||
		!isLowerHex(attempt.ReleaseSHA256, sha256.Size*2) || !isLowerHex(attempt.CompletedInventorySHA256, sha256.Size*2) {
		return fmt.Errorf("%w: invalid first-start activation attempt", ErrMigrationMismatch)
	}
	attempted, err := time.Parse(time.RFC3339, attempt.AttemptedAt)
	if err != nil || attempted.UTC().Format(time.RFC3339) != attempt.AttemptedAt {
		return fmt.Errorf("%w: invalid first-start activation attempt timestamp", ErrMigrationMismatch)
	}
	return nil
}

func validateHashiCorpFirstStartActivationComplete(complete HashiCorpFirstStartActivationComplete) error {
	if complete.Format != hashicorpFirstStartActivationCompleteFormat || complete.FormatVersion != hashicorpFirstStartActivationVersion ||
		!migrationIDPattern.MatchString(complete.RolloutMigrationID) || !isLowerHex(complete.HoldSHA256, sha256.Size*2) ||
		!isLowerHex(complete.ReleaseSHA256, sha256.Size*2) || !isLowerHex(complete.CompletedInventorySHA256, sha256.Size*2) || complete.ActivatedTerm == 0 {
		return fmt.Errorf("%w: invalid first-start activation completion", ErrMigrationMismatch)
	}
	activated, err := time.Parse(time.RFC3339, complete.ActivatedAt)
	if err != nil || activated.UTC().Format(time.RFC3339) != complete.ActivatedAt {
		return fmt.Errorf("%w: invalid first-start activation completion timestamp", ErrMigrationMismatch)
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
