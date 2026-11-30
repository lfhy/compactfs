package authority

// This file binds the complete set of first-start sidecars.  It is an offline
// all-member preflight record; it never opens Raft or promotes a serving gate.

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
	hashicorpFirstStartRestoreBundleFormat   = "compactfs-hashicorp-first-start-restore-bundle"
	hashicorpFirstStartRestoreBundleVersion  = uint32(1)
	hashicorpFirstStartRestoreBundleFile     = "hashicorp-first-start-restore-bundle.json"
	maxHashicorpFirstStartRestoreBundleBytes = int64(128 << 10)
)

// HashiCorpFirstStartRestoreBundleMember records the exact canonical sidecar
// bytes selected for one target member.
type HashiCorpFirstStartRestoreBundleMember struct {
	NodeID        string `json:"node_id"`
	SidecarSHA256 string `json:"sidecar_sha256"`
}

// HashiCorpFirstStartRestoreBundle binds every target member to one common
// migration, receipt, and initializing seed inventory.  It is evidence only.
type HashiCorpFirstStartRestoreBundle struct {
	Format               string                                   `json:"format"`
	FormatVersion        uint32                                   `json:"format_version"`
	AuthorityMigrationID string                                   `json:"authority_migration_id"`
	TargetMigrationID    string                                   `json:"target_migration_id"`
	TargetDigest         string                                   `json:"target_digest"`
	ReceiptSHA256        string                                   `json:"receipt_sha256"`
	SeedInventorySHA256  string                                   `json:"seed_inventory_sha256"`
	Members              []HashiCorpFirstStartRestoreBundleMember `json:"members"`
	CreatedAt            string                                   `json:"created_at"`
}

// HashiCorpFirstStartRestoreBundlePath returns the reserved coordinator path.
func HashiCorpFirstStartRestoreBundlePath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartRestoreBundleFile)
}

// HashiCorpFirstStartRestoreSHA256 returns the digest of one canonical
// sidecar after validating its local schema.
func HashiCorpFirstStartRestoreSHA256(sidecar HashiCorpFirstStartRestore) (string, error) {
	raw, err := MarshalHashiCorpFirstStartRestore(sidecar)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// BuildHashiCorpFirstStartRestoreBundle constructs a complete all-member
// bundle. Missing or extra sidecars are rejected before any bytes are written.
func BuildHashiCorpFirstStartRestoreBundle(
	authority AuthorityMigrationManifest,
	target HashiCorpTargetManifest,
	receipt AuthorityConversionReceipt,
	seed HashiCorpAuthoritySeedInventory,
	sidecars map[string]HashiCorpFirstStartRestore,
	now time.Time,
) (HashiCorpFirstStartRestoreBundle, error) {
	var bundle HashiCorpFirstStartRestoreBundle
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return bundle, err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authority, target); err != nil {
		return bundle, err
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, seed); err != nil {
		return bundle, err
	}
	if len(sidecars) != len(target.Members) {
		return bundle, fmt.Errorf("%w: first-start sidecar set has %d members, want %d", ErrMigrationMismatch, len(sidecars), len(target.Members))
	}
	keys := make(map[string]struct{}, len(target.Members))
	members := make([]HashiCorpFirstStartRestoreBundleMember, 0, len(target.Members))
	for _, member := range target.Members {
		sidecar, ok := sidecars[member.NodeID]
		if !ok {
			return bundle, fmt.Errorf("%w: first-start sidecar is missing member %q", ErrMigrationMismatch, member.NodeID)
		}
		if err := ValidateHashiCorpFirstStartRestore(sidecar, authority, target, receipt, seed, member.NodeID); err != nil {
			return bundle, fmt.Errorf("validate first-start sidecar for %s: %w", member.NodeID, err)
		}
		digest, err := HashiCorpFirstStartRestoreSHA256(sidecar)
		if err != nil {
			return bundle, err
		}
		members = append(members, HashiCorpFirstStartRestoreBundleMember{NodeID: member.NodeID, SidecarSHA256: digest})
		keys[member.NodeID] = struct{}{}
	}
	for nodeID := range sidecars {
		if _, ok := keys[nodeID]; !ok {
			return bundle, fmt.Errorf("%w: first-start sidecar has unknown member %q", ErrMigrationMismatch, nodeID)
		}
	}
	receiptDigest, err := AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		return bundle, err
	}
	seedDigest, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		return bundle, err
	}
	bundle = HashiCorpFirstStartRestoreBundle{
		Format: hashicorpFirstStartRestoreBundleFormat, FormatVersion: hashicorpFirstStartRestoreBundleVersion,
		AuthorityMigrationID: authority.MigrationID, TargetMigrationID: target.MigrationID,
		TargetDigest: target.TargetDigest, ReceiptSHA256: receiptDigest, SeedInventorySHA256: seedDigest,
		Members: members, CreatedAt: now.UTC().Format(time.RFC3339),
	}
	if err := validateHashiCorpFirstStartRestoreBundle(bundle); err != nil {
		return HashiCorpFirstStartRestoreBundle{}, err
	}
	return bundle, nil
}

// ValidateHashiCorpFirstStartRestoreBundle validates all member sidecars and
// their common evidence binding. It never authorizes Node.Start or serving.
func ValidateHashiCorpFirstStartRestoreBundle(
	bundle HashiCorpFirstStartRestoreBundle,
	authority AuthorityMigrationManifest,
	target HashiCorpTargetManifest,
	receipt AuthorityConversionReceipt,
	seed HashiCorpAuthoritySeedInventory,
	sidecars map[string]HashiCorpFirstStartRestore,
) error {
	if err := validateHashiCorpFirstStartRestoreBundle(bundle); err != nil {
		return err
	}
	want, err := BuildHashiCorpFirstStartRestoreBundle(authority, target, receipt, seed, sidecars, parseBundleCreatedAt(bundle.CreatedAt))
	if err != nil {
		return err
	}
	if bundle.AuthorityMigrationID != want.AuthorityMigrationID || bundle.TargetMigrationID != want.TargetMigrationID ||
		bundle.TargetDigest != want.TargetDigest || bundle.ReceiptSHA256 != want.ReceiptSHA256 ||
		bundle.SeedInventorySHA256 != want.SeedInventorySHA256 || bundle.CreatedAt != want.CreatedAt ||
		!sameFirstStartBundleMembers(bundle.Members, want.Members) {
		return fmt.Errorf("%w: first-start restore bundle differs from current evidence", ErrMigrationMismatch)
	}
	return nil
}

// MarshalHashiCorpFirstStartRestoreBundle returns canonical JSON for a bundle.
func MarshalHashiCorpFirstStartRestoreBundle(bundle HashiCorpFirstStartRestoreBundle) ([]byte, error) {
	if err := validateHashiCorpFirstStartRestoreBundle(bundle); err != nil {
		return nil, err
	}
	return json.Marshal(bundle)
}

// LoadHashiCorpFirstStartRestoreBundle reads one strict canonical bundle.
func LoadHashiCorpFirstStartRestoreBundle(path string) (HashiCorpFirstStartRestoreBundle, error) {
	var bundle HashiCorpFirstStartRestoreBundle
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return bundle, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxHashicorpFirstStartRestoreBundleBytes)
	if err != nil {
		return bundle, fmt.Errorf("%w: read first-start restore bundle: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return bundle, fmt.Errorf("%w: first-start restore bundle: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&bundle); err != nil {
		return bundle, fmt.Errorf("%w: decode first-start restore bundle: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return bundle, fmt.Errorf("%w: first-start restore bundle has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(bundle)
	if err != nil || !bytes.Equal(raw, canonical) {
		return bundle, fmt.Errorf("%w: first-start restore bundle is not canonical JSON", ErrMigrationMismatch)
	}
	if err := validateHashiCorpFirstStartRestoreBundle(bundle); err != nil {
		return bundle, err
	}
	return bundle, nil
}

// LoadAndValidateHashiCorpFirstStartRestoreBundle loads the coordinator bundle
// and the canonical sidecar below every existing member state directory. It
// is the pre-Start check a rollout coordinator can call; it never inspects or
// starts Raft and never treats the bundle as serving authorization.
func LoadAndValidateHashiCorpFirstStartRestoreBundle(
	bundlePath string,
	authority AuthorityMigrationManifest,
	target HashiCorpTargetManifest,
	receipt AuthorityConversionReceipt,
	seed HashiCorpAuthoritySeedInventory,
	directories map[string]string,
) (HashiCorpFirstStartRestoreBundle, error) {
	bundle, err := LoadHashiCorpFirstStartRestoreBundle(bundlePath)
	if err != nil {
		return HashiCorpFirstStartRestoreBundle{}, err
	}
	normalized, err := normalizeHashiCorpStateDirectories(target, directories, true)
	if err != nil {
		return HashiCorpFirstStartRestoreBundle{}, err
	}
	sidecars := make(map[string]HashiCorpFirstStartRestore, len(normalized))
	for _, member := range target.Members {
		sidecar, loadErr := LoadHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(normalized[member.NodeID]))
		if loadErr != nil {
			return HashiCorpFirstStartRestoreBundle{}, fmt.Errorf("%w: load first-start sidecar for %s: %v", ErrMigrationMismatch, member.NodeID, loadErr)
		}
		sidecars[member.NodeID] = sidecar
	}
	if err := ValidateHashiCorpFirstStartRestoreBundle(bundle, authority, target, receipt, seed, sidecars); err != nil {
		return HashiCorpFirstStartRestoreBundle{}, err
	}
	return bundle, nil
}

// PublishHashiCorpFirstStartRestoreBundle publishes a canonical bundle with
// no-replace semantics. Exact retries are idempotent; different bytes fork.
func PublishHashiCorpFirstStartRestoreBundle(path string, bundle HashiCorpFirstStartRestoreBundle) error {
	if err := validateHashiCorpFirstStartRestoreBundle(bundle); err != nil {
		return err
	}
	raw, err := MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		return err
	}
	path, err = filepath.Abs(path)
	if err != nil || path == "." || path == string(filepath.Separator) {
		return fmt.Errorf("%w: invalid first-start restore bundle path", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	if info, statErr := os.Lstat(path); statErr == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: first-start restore bundle is not a regular file", ErrMigrationMismatch)
		}
		got, readErr := readHashiCorpRegularFile(path, maxHashicorpFirstStartRestoreBundleBytes)
		if readErr != nil {
			return fmt.Errorf("%w: read existing first-start restore bundle: %v", ErrMigrationMismatch, readErr)
		}
		if bytes.Equal(got, raw) {
			return nil
		}
		return ErrMigrationFork
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-first-start-restore-bundle-*")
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
			return PublishHashiCorpFirstStartRestoreBundle(path, bundle)
		}
		return fmt.Errorf("%w: publish first-start restore bundle: %v", ErrMigrationMismatch, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}

func validateHashiCorpFirstStartRestoreBundle(bundle HashiCorpFirstStartRestoreBundle) error {
	if bundle.Format != hashicorpFirstStartRestoreBundleFormat || bundle.FormatVersion != hashicorpFirstStartRestoreBundleVersion ||
		!migrationIDPattern.MatchString(bundle.AuthorityMigrationID) || !migrationIDPattern.MatchString(bundle.TargetMigrationID) || len(bundle.Members) == 0 {
		return fmt.Errorf("%w: unsupported first-start restore bundle identity", ErrMigrationMismatch)
	}
	for label, digest := range map[string]string{"target": bundle.TargetDigest, "receipt": bundle.ReceiptSHA256, "seed inventory": bundle.SeedInventorySHA256} {
		if !isLowerHex(digest, 64) {
			return fmt.Errorf("%w: invalid first-start restore bundle %s digest", ErrMigrationMismatch, label)
		}
	}
	created, err := time.Parse(time.RFC3339, bundle.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != bundle.CreatedAt {
		return fmt.Errorf("%w: invalid first-start restore bundle timestamp", ErrMigrationMismatch)
	}
	previous := ""
	for _, member := range bundle.Members {
		if member.NodeID == "" || (previous != "" && member.NodeID <= previous) || !isLowerHex(member.SidecarSHA256, 64) {
			return fmt.Errorf("%w: invalid or unsorted first-start restore bundle member %q", ErrMigrationMismatch, member.NodeID)
		}
		previous = member.NodeID
	}
	return nil
}

func sameFirstStartBundleMembers(left, right []HashiCorpFirstStartRestoreBundleMember) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func parseBundleCreatedAt(value string) time.Time {
	created, _ := time.Parse(time.RFC3339, value)
	return created
}
