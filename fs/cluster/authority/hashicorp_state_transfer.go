package authority

// This file contains the explicit offline transfer boundary for already
// materialized HashiCorp member state. It composes the read-only inventory,
// per-member materializer, and quarantine APIs without modifying the
// Authority migration executor. There is deliberately no cross-directory
// transaction and no WAL conversion or process start here.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lfhy/compactfs/utils"
)

// ExecuteHashiCorpTargetStateMigration copies an already materialized target
// state from source member directories into destination member directories.
// The target manifest and source inventory are canonical operator records; the
// source directories are re-inspected before and during the copy. The result
// inventory is published without replacement at destinationInventoryPath.
// Existing identical destinations and inventory are accepted idempotently.
// This function never creates or converts a Raft WAL and never starts a node.
func ExecuteHashiCorpTargetStateMigration(targetManifestPath, sourceInventoryPath string, sources, destinations map[string]string, destinationInventoryPath string) (HashiCorpTargetStateInventory, error) {
	var zero HashiCorpTargetStateInventory
	target, err := LoadHashiCorpTargetManifest(targetManifestPath)
	if err != nil {
		return zero, err
	}
	if err := rejectHashiCorpTransferInventoryOverlap(sourceInventoryPath, sources); err != nil {
		return zero, err
	}
	if err := rejectHashiCorpTransferInventoryOverlap(destinationInventoryPath, destinations); err != nil {
		return zero, err
	}
	if err := rejectHashiCorpTransferInventoryOverlap(sourceInventoryPath, destinations); err != nil {
		return zero, err
	}
	if err := rejectHashiCorpTransferInventoryOverlap(destinationInventoryPath, sources); err != nil {
		return zero, err
	}
	sourceInventory, err := LoadHashiCorpTargetStateInventory(sourceInventoryPath, target)
	if err != nil {
		return zero, err
	}
	if err := ValidateHashiCorpTargetState(target, sourceInventory, sources); err != nil {
		return zero, err
	}
	result, err := MaterializeHashiCorpTargetState(target, sources, destinations)
	if err != nil {
		return zero, err
	}
	if err := ValidateHashiCorpTargetState(target, result, destinations); err != nil {
		return zero, err
	}
	return publishHashiCorpTargetStateInventory(destinationInventoryPath, target, result)
}

// PublishHashiCorpTargetStateInventory publishes a canonical, no-replace
// inventory for an already inspected target state. It is used by rollback
// proof handling when opening Raft has changed election metadata in raft.db;
// the pre-start inventory remains untouched as the transfer record.
func PublishHashiCorpTargetStateInventory(path string, target HashiCorpTargetManifest, inventory HashiCorpTargetStateInventory) error {
	_, err := publishHashiCorpTargetStateInventory(path, target, inventory)
	return err
}

// RollbackHashiCorpTargetStateMigration validates any still-present member
// directories against the published destination inventory, then moves them
// to quarantine without deleting data. Missing members are accepted so a
// retry after a partial quarantine can finish. The inventory remains in place
// as durable evidence and is no longer a serving-state assertion once member
// directories have been quarantined.
func RollbackHashiCorpTargetStateMigration(targetManifestPath, destinationInventoryPath string, destinations map[string]string, quarantineRoot string) error {
	target, err := LoadHashiCorpTargetManifest(targetManifestPath)
	if err != nil {
		return err
	}
	if err := rejectHashiCorpTransferInventoryOverlap(destinationInventoryPath, destinations); err != nil {
		return err
	}
	inventory, err := LoadHashiCorpTargetStateInventory(destinationInventoryPath, target)
	if err != nil {
		return err
	}
	destinationDirs, err := normalizeHashiCorpStateDirectories(target, destinations, false)
	if err != nil {
		return err
	}
	want := make(map[string]HashiCorpTargetStateRecord, len(inventory.Members))
	for _, record := range inventory.Members {
		want[record.NodeID] = record
	}
	for _, member := range target.Members {
		path := destinationDirs[member.NodeID]
		info, statErr := os.Lstat(path)
		if errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return fmt.Errorf("%w: inspect destination state for %q: %v", ErrMigrationMismatch, member.NodeID, statErr)
		}
		got, inspectErr := inspectHashiCorpTargetStateMember(target, member, path)
		if inspectErr != nil {
			return inspectErr
		}
		if got != want[member.NodeID] {
			return fmt.Errorf("%w: destination state for %q differs from published inventory", ErrMigrationMismatch, member.NodeID)
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: destination state for %q is not a regular directory", ErrMigrationMismatch, member.NodeID)
		}
	}
	return quarantineHashiCorpTargetState(target, destinations, quarantineRoot, want)
}

func rejectHashiCorpTransferInventoryOverlap(inventoryPath string, directories map[string]string) error {
	if strings.TrimSpace(inventoryPath) == "" {
		return fmt.Errorf("%w: inventory path is required", ErrMigrationMismatch)
	}
	normalized, err := normalizeHashiCorpInventoryPath(inventoryPath)
	if err != nil {
		return err
	}
	inventoryPath = normalized
	for _, directory := range directories {
		directory, err := filepath.Abs(directory)
		if err != nil || pathsOverlapEither(inventoryPath, directory) {
			return fmt.Errorf("%w: inventory path overlaps member state", ErrMigrationMismatch)
		}
	}
	return nil
}

// publishHashiCorpTargetStateInventory returns the canonical record actually
// published at path. Observation time is not part of state identity, so a retry
// with identical validated members retains the first record and its CreatedAt.
func publishHashiCorpTargetStateInventory(path string, target HashiCorpTargetManifest, inventory HashiCorpTargetStateInventory) (HashiCorpTargetStateInventory, error) {
	var zero HashiCorpTargetStateInventory
	if err := ValidateHashiCorpTargetStateInventory(target, inventory); err != nil {
		return zero, err
	}
	if strings.TrimSpace(path) == "" {
		return zero, fmt.Errorf("%w: invalid HashiCorp destination inventory path", ErrMigrationMismatch)
	}
	raw, err := json.Marshal(inventory)
	if err != nil {
		return zero, err
	}
	path, err = normalizeHashiCorpInventoryPath(path)
	if err != nil {
		return zero, err
	}
	parent := filepath.Dir(path)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return zero, err
	}
	if info, statErr := os.Lstat(path); statErr == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return zero, fmt.Errorf("%w: destination inventory is not a regular file", ErrMigrationMismatch)
		}
		existing, loadErr := LoadHashiCorpTargetStateInventory(path, target)
		if loadErr != nil {
			return zero, loadErr
		}
		// Both records have passed the same full format/target validation.
		// Compare every member field, including snapshot counts and sizes;
		// CreatedAt only records when the unchanged state was observed.
		if !sameHashiCorpStateInventoryMembers(existing, inventory) {
			return zero, fmt.Errorf("%w: destination inventory already describes another state", ErrMigrationMismatch)
		}
		return existing, nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return zero, fmt.Errorf("%w: inspect destination inventory: %v", ErrMigrationMismatch, statErr)
	}
	tmp, err := os.CreateTemp(parent, ".compactfs-hashicorp-inventory-*")
	if err != nil {
		return zero, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return zero, err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return zero, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return zero, err
	}
	if err := tmp.Close(); err != nil {
		return zero, err
	}
	if err := os.Link(tmpName, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return publishHashiCorpTargetStateInventory(path, target, inventory)
		}
		return zero, fmt.Errorf("%w: publish destination inventory: %v", ErrMigrationMismatch, err)
	}
	if err := utils.SyncDir(parent); err != nil {
		return zero, err
	}
	return inventory, nil
}
