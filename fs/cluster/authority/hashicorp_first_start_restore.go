package authority

// This file contains the offline first-start restore sidecar.  The sidecar
// binds one initializing seed member to the exact migration, target, receipt,
// and seed inventory that produced it.  It is evidence for a later, explicit
// restore executor; loading or publishing it never changes the serving gate,
// opens Raft, restores a snapshot, or marks a member complete.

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
	hashicorpFirstStartRestoreFormat   = "compactfs-hashicorp-first-start-restore"
	hashicorpFirstStartRestoreVersion  = uint32(1)
	hashicorpFirstStartRestoreFile     = "hashicorp-first-start-restore.json"
	maxHashicorpFirstStartRestoreBytes = int64(64 << 10)
)

// HashiCorpFirstStartRestore binds one local initializing seed member to the
// exact offline conversion evidence it was built from.  It does not contain
// WAL or application state and is never a serving authorization.
type HashiCorpFirstStartRestore struct {
	Format               string `json:"format"`
	FormatVersion        uint32 `json:"format_version"`
	AuthorityMigrationID string `json:"authority_migration_id"`
	TargetMigrationID    string `json:"target_migration_id"`
	TargetDigest         string `json:"target_digest"`
	NodeID               string `json:"node_id"`
	ReceiptSHA256        string `json:"receipt_sha256"`
	SeedInventorySHA256  string `json:"seed_inventory_sha256"`
	SeedStateSHA256      string `json:"seed_state_sha256"`
	CreatedAt            string `json:"created_at"`
}

// HashiCorpFirstStartRestorePath returns the reserved offline sidecar path
// under a destination Authority directory.
func HashiCorpFirstStartRestorePath(directory string) string {
	return filepath.Join(directory, hashicorpFirstStartRestoreFile)
}

// AuthorityConversionReceiptSHA256 returns the SHA-256 of the receipt's
// canonical JSON representation.  It validates the receipt before hashing.
func AuthorityConversionReceiptSHA256(receipt AuthorityConversionReceipt) (string, error) {
	raw, err := MarshalAuthorityConversionReceipt(receipt)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// HashiCorpAuthoritySeedInventorySHA256 returns the SHA-256 of the complete,
// canonical initializing seed inventory.  CreatedAt is intentionally covered:
// a restore sidecar must identify the exact inventory it observed.
func HashiCorpAuthoritySeedInventorySHA256(target HashiCorpTargetManifest, inventory HashiCorpAuthoritySeedInventory) (string, error) {
	if err := ValidateHashiCorpAuthoritySeedInventory(target, inventory); err != nil {
		return "", err
	}
	raw, err := json.Marshal(inventory)
	if err != nil {
		return "", fmt.Errorf("%w: encode HashiCorp seed inventory digest: %v", ErrMigrationMismatch, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// MarshalHashiCorpFirstStartRestore returns canonical JSON for a sidecar.
// External evidence binding is performed by ValidateHashiCorpFirstStartRestore.
func MarshalHashiCorpFirstStartRestore(sidecar HashiCorpFirstStartRestore) ([]byte, error) {
	if err := validateHashiCorpFirstStartRestore(sidecar); err != nil {
		return nil, err
	}
	return json.Marshal(sidecar)
}

// BuildHashiCorpFirstStartRestore builds a sidecar for one initializing seed
// member.  All supplied evidence is validated before any bytes are written.
func BuildHashiCorpFirstStartRestore(
	authority AuthorityMigrationManifest,
	target HashiCorpTargetManifest,
	receipt AuthorityConversionReceipt,
	seed HashiCorpAuthoritySeedInventory,
	nodeID string,
	now time.Time,
) (HashiCorpFirstStartRestore, error) {
	var sidecar HashiCorpFirstStartRestore
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return sidecar, err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authority, target); err != nil {
		return sidecar, err
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, seed); err != nil {
		return sidecar, err
	}
	record, ok := hashicorpSeedMember(seed, nodeID)
	if !ok {
		return sidecar, fmt.Errorf("%w: seed inventory has no member %q", ErrMigrationMismatch, nodeID)
	}
	receiptDigest, err := AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		return sidecar, err
	}
	seedDigest, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		return sidecar, err
	}
	sidecar = HashiCorpFirstStartRestore{
		Format:               hashicorpFirstStartRestoreFormat,
		FormatVersion:        hashicorpFirstStartRestoreVersion,
		AuthorityMigrationID: authority.MigrationID,
		TargetMigrationID:    target.MigrationID,
		TargetDigest:         target.TargetDigest,
		NodeID:               nodeID,
		ReceiptSHA256:        receiptDigest,
		SeedInventorySHA256:  seedDigest,
		SeedStateSHA256:      record.StateSHA256,
		CreatedAt:            now.UTC().Format(time.RFC3339),
	}
	if err := validateHashiCorpFirstStartRestore(sidecar); err != nil {
		return HashiCorpFirstStartRestore{}, err
	}
	return sidecar, nil
}

// ValidateHashiCorpFirstStartRestore validates the sidecar and rebinds every
// digest to the supplied current evidence.  This is an offline check only;
// it does not authorize Node.Start or a serving transition.
func ValidateHashiCorpFirstStartRestore(
	sidecar HashiCorpFirstStartRestore,
	authority AuthorityMigrationManifest,
	target HashiCorpTargetManifest,
	receipt AuthorityConversionReceipt,
	seed HashiCorpAuthoritySeedInventory,
	nodeID string,
) error {
	if err := validateHashiCorpFirstStartRestore(sidecar); err != nil {
		return err
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return err
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authority, target); err != nil {
		return err
	}
	if err := ValidateHashiCorpAuthoritySeedInventory(target, seed); err != nil {
		return err
	}
	if nodeID == "" || sidecar.AuthorityMigrationID != authority.MigrationID ||
		sidecar.TargetMigrationID != target.MigrationID || sidecar.TargetDigest != target.TargetDigest ||
		sidecar.NodeID != nodeID {
		return fmt.Errorf("%w: first-start restore identity differs", ErrMigrationMismatch)
	}
	receiptDigest, err := AuthorityConversionReceiptSHA256(receipt)
	if err != nil {
		return err
	}
	seedDigest, err := HashiCorpAuthoritySeedInventorySHA256(target, seed)
	if err != nil {
		return err
	}
	if sidecar.ReceiptSHA256 != receiptDigest || sidecar.SeedInventorySHA256 != seedDigest {
		return fmt.Errorf("%w: first-start restore evidence digest differs", ErrMigrationMismatch)
	}
	record, ok := hashicorpSeedMember(seed, nodeID)
	if !ok || sidecar.SeedStateSHA256 != record.StateSHA256 {
		return fmt.Errorf("%w: first-start restore member state differs", ErrMigrationMismatch)
	}
	return nil
}

// LoadHashiCorpFirstStartRestore reads one strict canonical sidecar.  External
// evidence binding is intentionally performed by ValidateHashiCorpFirstStartRestore.
func LoadHashiCorpFirstStartRestore(path string) (HashiCorpFirstStartRestore, error) {
	var sidecar HashiCorpFirstStartRestore
	normalized, err := normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return sidecar, err
	}
	raw, err := readHashiCorpRegularFile(normalized, maxHashicorpFirstStartRestoreBytes)
	if err != nil {
		return sidecar, fmt.Errorf("%w: read first-start restore sidecar: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return sidecar, fmt.Errorf("%w: first-start restore sidecar: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&sidecar); err != nil {
		return sidecar, fmt.Errorf("%w: decode first-start restore sidecar: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return sidecar, fmt.Errorf("%w: first-start restore sidecar has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(sidecar)
	if err != nil || !bytes.Equal(raw, canonical) {
		return sidecar, fmt.Errorf("%w: first-start restore sidecar is not canonical JSON", ErrMigrationMismatch)
	}
	if err := validateHashiCorpFirstStartRestore(sidecar); err != nil {
		return sidecar, err
	}
	return sidecar, nil
}

// PublishHashiCorpFirstStartRestore writes a canonical sidecar with
// no-replace semantics. Exact retries are idempotent; different bytes are a
// migration fork. The operation only publishes evidence and never starts a
// target node.
func PublishHashiCorpFirstStartRestore(path string, sidecar HashiCorpFirstStartRestore) error {
	if err := validateHashiCorpFirstStartRestore(sidecar); err != nil {
		return err
	}
	raw, err := MarshalHashiCorpFirstStartRestore(sidecar)
	if err != nil {
		return err
	}
	path, err = filepath.Abs(path)
	if err != nil || path == "." || path == string(filepath.Separator) {
		return fmt.Errorf("%w: invalid first-start restore sidecar path", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(path); err != nil {
		return err
	}
	if info, statErr := os.Lstat(path); statErr == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: first-start restore sidecar is not a regular file", ErrMigrationMismatch)
		}
		got, readErr := readHashiCorpRegularFile(path, maxHashicorpFirstStartRestoreBytes)
		if readErr != nil {
			return fmt.Errorf("%w: read existing first-start restore sidecar: %v", ErrMigrationMismatch, readErr)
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
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-first-start-restore-*")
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
			return PublishHashiCorpFirstStartRestore(path, sidecar)
		}
		return fmt.Errorf("%w: publish first-start restore sidecar: %v", ErrMigrationMismatch, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}

func validateHashiCorpFirstStartRestore(sidecar HashiCorpFirstStartRestore) error {
	if sidecar.Format != hashicorpFirstStartRestoreFormat || sidecar.FormatVersion != hashicorpFirstStartRestoreVersion ||
		!migrationIDPattern.MatchString(sidecar.AuthorityMigrationID) || !migrationIDPattern.MatchString(sidecar.TargetMigrationID) ||
		sidecar.NodeID == "" {
		return fmt.Errorf("%w: unsupported first-start restore sidecar identity", ErrMigrationMismatch)
	}
	for label, digest := range map[string]string{
		"target": sidecar.TargetDigest, "receipt": sidecar.ReceiptSHA256,
		"seed inventory": sidecar.SeedInventorySHA256, "seed state": sidecar.SeedStateSHA256,
	} {
		if !isLowerHex(digest, 64) {
			return fmt.Errorf("%w: invalid first-start restore %s digest", ErrMigrationMismatch, label)
		}
	}
	created, err := time.Parse(time.RFC3339, sidecar.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != sidecar.CreatedAt {
		return fmt.Errorf("%w: invalid first-start restore timestamp", ErrMigrationMismatch)
	}
	return nil
}

func hashicorpSeedMember(seed HashiCorpAuthoritySeedInventory, nodeID string) (HashiCorpTargetStateRecord, bool) {
	for _, record := range seed.Members {
		if record.NodeID == nodeID {
			return record, true
		}
	}
	return HashiCorpTargetStateRecord{}, false
}
