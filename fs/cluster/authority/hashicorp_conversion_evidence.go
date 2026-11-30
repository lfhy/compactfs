package authority

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// PublishHashiCorpConversionEvidence promotes an already validated target
// bundle into the reserved files consumed by Authority startup. All source
// records are loaded and bound before the first destination write; each file
// is then published with its canonical no-replace protocol. A crash between
// files leaves a fail-closed partial bundle, never a weaker startup proof.
// The target inventory is completed-state evidence; initializing seed
// inventories are intentionally rejected by LoadHashiCorpTargetStateInventory.
func PublishHashiCorpConversionEvidence(destinationDirectory string, authority AuthorityMigrationManifest, target HashiCorpTargetManifest, receiptPath, inventoryPath string) error {
	destinationDirectory, err := normalizeHashiCorpEvidenceDirectory(destinationDirectory)
	if err != nil {
		return err
	}
	destinationAuthority, err := LoadAuthorityMigrationManifest(destinationDirectory)
	if err != nil {
		return fmt.Errorf("load destination Authority migration: %w", err)
	}
	if destinationAuthority != authority {
		return fmt.Errorf("%w: destination Authority migration differs", ErrMigrationMismatch)
	}
	receipt, err := LoadAuthorityConversionReceipt(receiptPath)
	if err != nil {
		return fmt.Errorf("load HashiCorp conversion receipt: %w", err)
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authority, target); err != nil {
		return fmt.Errorf("HashiCorp conversion receipt rejected: %w", err)
	}
	inventory, err := LoadHashiCorpTargetStateInventory(inventoryPath, target)
	if err != nil {
		return fmt.Errorf("load completed HashiCorp target inventory: %w", err)
	}
	if err := PublishAuthorityConversionReceipt(AuthorityConversionReceiptPath(destinationDirectory), receipt); err != nil {
		return fmt.Errorf("publish HashiCorp conversion receipt: %w", err)
	}
	if err := PublishHashiCorpTargetStateInventory(AuthorityConversionInventoryPath(destinationDirectory), target, inventory); err != nil {
		return fmt.Errorf("publish completed HashiCorp target inventory: %w", err)
	}
	// The target manifest is the final visibility marker. If publication is
	// interrupted before it, the receipt marker makes startup fail closed;
	// publishing target first would leave the old no-receipt compatibility path.
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(destinationDirectory), target); err != nil {
		return fmt.Errorf("publish HashiCorp target manifest: %w", err)
	}
	return nil
}

func normalizeHashiCorpEvidenceDirectory(directory string) (string, error) {
	if strings.TrimSpace(directory) == "" {
		return "", fmt.Errorf("%w: HashiCorp evidence destination is empty", ErrMigrationMismatch)
	}
	absolute, err := filepath.Abs(directory)
	if err != nil || absolute == "." || absolute == string(filepath.Separator) {
		return "", fmt.Errorf("%w: invalid HashiCorp evidence destination", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(absolute); err != nil {
		return "", err
	}
	info, err := os.Lstat(absolute)
	if errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("%w: HashiCorp evidence destination does not exist", ErrMigrationMismatch)
	}
	if err != nil {
		return "", fmt.Errorf("%w: inspect HashiCorp evidence destination: %v", ErrMigrationMismatch, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: HashiCorp evidence destination is not a regular directory", ErrMigrationMismatch)
	}
	return absolute, nil
}
