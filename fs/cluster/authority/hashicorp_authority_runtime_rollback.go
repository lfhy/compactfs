package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils"
)

type hashicorpAuthorityRollbackRoot struct {
	node, destination, quarantine, selected string
}

// InspectHashiCorpAuthorityRuntimeRootSetForRollback inspects completed, stopped
// runtime roots in exactly one of their destination/quarantine locations. The
// configured state map must still name destination/hashicorp. No directory is
// moved, and an initializing or previously detached member is rejected.
func InspectHashiCorpAuthorityRuntimeRootSetForRollback(sourceDirectory string, target HashiCorpTargetManifest, authorityManifest AuthorityMigrationManifest, destinations, quarantines, targetStateDirectories map[string]string, now time.Time) (HashiCorpTargetStateInventory, error) {
	inventory, _, err := inspectHashiCorpAuthorityRuntimeRootSetForRollback(sourceDirectory, target, authorityManifest, destinations, quarantines, targetStateDirectories, now)
	return inventory, err
}

// RollbackHashiCorpAuthorityRuntimeRootSetToQuarantines quarantines completed,
// stopped runtime roots intact after checking every root and nested member
// against the caller's proof-bound inventory. The caller must first validate
// its operator rollback proof and durably publish that inventory. Existing
// whole-root quarantines are revalidated; split nested state is never repaired
// or removed. Publication uses no-replace rename and syncs both parents.
// This is per-directory isolation, not a cross-directory transaction.
func RollbackHashiCorpAuthorityRuntimeRootSetToQuarantines(sourceDirectory string, target HashiCorpTargetManifest, authorityManifest AuthorityMigrationManifest, inventory HashiCorpTargetStateInventory, destinations, quarantines, targetStateDirectories map[string]string) error {
	if err := ValidateHashiCorpTargetStateInventory(target, inventory); err != nil {
		return err
	}
	created, err := time.Parse(time.RFC3339, inventory.CreatedAt)
	if err != nil {
		return err
	}
	current, roots, err := inspectHashiCorpAuthorityRuntimeRootSetForRollback(sourceDirectory, target, authorityManifest, destinations, quarantines, targetStateDirectories, created)
	if err != nil {
		return err
	}
	wantRaw, _ := json.Marshal(inventory.Members)
	gotRaw, _ := json.Marshal(current.Members)
	if !bytes.Equal(wantRaw, gotRaw) {
		return fmt.Errorf("%w: opened Authority rollback member state differs from proof-bound inventory", ErrMigrationMismatch)
	}
	return quarantineHashiCorpAuthorityRoots(roots, publishHashiCorpDirectoryNoReplace)
}

func inspectHashiCorpAuthorityRuntimeRootSetForRollback(sourceDirectory string, target HashiCorpTargetManifest, authorityManifest AuthorityMigrationManifest, destinations, quarantines, targetStateDirectories map[string]string, now time.Time) (HashiCorpTargetStateInventory, []hashicorpAuthorityRollbackRoot, error) {
	var empty HashiCorpTargetStateInventory
	roots, err := resolveHashiCorpAuthorityRollbackRoots(sourceDirectory, target, authorityManifest, destinations, quarantines)
	if err != nil {
		return empty, nil, err
	}
	configuredState, err := normalizeHashiCorpStateDirectories(target, targetStateDirectories, false)
	if err != nil {
		return empty, nil, err
	}
	selectedRoots := make(map[string]string, len(roots))
	selectedStates := make(map[string]string, len(roots))
	for _, root := range roots {
		if configuredState[root.node] != filepath.Join(root.destination, hashicorpStateDirName) {
			return empty, nil, fmt.Errorf("%w: rollback state for %q must be exactly destination/hashicorp", ErrMigrationMismatch, root.node)
		}
		selectedRoots[root.node] = root.selected
		selectedStates[root.node] = filepath.Join(root.selected, hashicorpStateDirName)
	}
	if err := ValidateHashiCorpAuthorityRuntimeRootSet(target, authorityManifest, selectedRoots, selectedStates); err != nil {
		return empty, nil, err
	}
	inventory, err := InspectHashiCorpTargetState(target, selectedStates, now)
	if err != nil {
		return empty, nil, err
	}
	return inventory, roots, nil
}

// resolveHashiCorpAuthorityRollbackRoots shares the strict fresh rollback's
// source/path/exactly-one boundary with opened runtime rollback. It performs
// no filesystem mutations; callers validate their distinct root phase before
// invoking the shared rename loop.
func resolveHashiCorpAuthorityRollbackRoots(sourceDirectory string, target HashiCorpTargetManifest, authorityManifest AuthorityMigrationManifest, destinations, quarantines map[string]string) ([]hashicorpAuthorityRollbackRoot, error) {
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authorityManifest); err != nil {
		return nil, err
	}
	sourceDirectory, err := filepath.Abs(sourceDirectory)
	if err != nil {
		return nil, fmt.Errorf("%w: source Authority directory: %v", ErrMigrationMismatch, err)
	}
	if err := rejectAuthorityMigrationPathSymlinks(sourceDirectory); err != nil {
		return nil, fmt.Errorf("%w: source Authority directory: %v", ErrMigrationMismatch, err)
	}
	resolvedDestinations, resolvedQuarantines, err := validateHashiCorpAuthorityRootQuarantinePaths(target, destinations, quarantines)
	if err != nil {
		return nil, err
	}
	for nodeID, path := range resolvedDestinations {
		if pathsOverlapEither(path, sourceDirectory) {
			return nil, fmt.Errorf("%w: Authority destination for %q overlaps source", ErrMigrationMismatch, nodeID)
		}
	}
	for nodeID, path := range resolvedQuarantines {
		if pathsOverlapEither(path, sourceDirectory) {
			return nil, fmt.Errorf("%w: Authority quarantine for %q overlaps source", ErrMigrationMismatch, nodeID)
		}
	}
	roots := make([]hashicorpAuthorityRollbackRoot, 0, len(target.Members))
	for _, nodeID := range targetMemberIDs(target) {
		destination, quarantine := resolvedDestinations[nodeID], resolvedQuarantines[nodeID]
		destinationInfo, destinationErr := os.Lstat(destination)
		if destinationErr != nil && !errors.Is(destinationErr, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: inspect Authority root %q: %v", ErrMigrationMismatch, nodeID, destinationErr)
		}
		quarantineInfo, quarantineErr := os.Lstat(quarantine)
		if quarantineErr != nil && !errors.Is(quarantineErr, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: inspect Authority root quarantine %q: %v", ErrMigrationMismatch, nodeID, quarantineErr)
		}
		destinationPresent, quarantinePresent := destinationErr == nil, quarantineErr == nil
		if destinationPresent == quarantinePresent {
			return nil, fmt.Errorf("%w: Authority root %q must exist in exactly one destination or quarantine", ErrMigrationMismatch, nodeID)
		}
		selected, info := destination, destinationInfo
		if !destinationPresent {
			selected, info = quarantine, quarantineInfo
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: Authority root %q is not a regular directory", ErrMigrationMismatch, nodeID)
		}
		roots = append(roots, hashicorpAuthorityRollbackRoot{node: nodeID, destination: destination, quarantine: quarantine, selected: selected})
	}
	return roots, nil
}

func quarantineHashiCorpAuthorityRoots(roots []hashicorpAuthorityRollbackRoot, rename func(string, string) error) error {
	for _, root := range roots {
		_, destinationErr := os.Lstat(root.destination)
		_, quarantineErr := os.Lstat(root.quarantine)
		destinationPresent, quarantinePresent := destinationErr == nil, quarantineErr == nil
		if (destinationErr != nil && !errors.Is(destinationErr, os.ErrNotExist)) || (quarantineErr != nil && !errors.Is(quarantineErr, os.ErrNotExist)) || destinationPresent == quarantinePresent {
			return fmt.Errorf("%w: Authority root %q changed destination/quarantine boundary before rename", ErrMigrationMismatch, root.node)
		}
		if destinationPresent {
			if err := utils.MkdirAll(filepath.Dir(root.quarantine), 0700); err != nil {
				return err
			}
			if err := rename(root.destination, root.quarantine); err != nil {
				return fmt.Errorf("%w: quarantine Authority root %q: %v", ErrMigrationMismatch, root.node, err)
			}
		}
		// A prior attempt may have renamed this root but failed a parent
		// Sync. Retry both barriers before acknowledging an existing quarantine.
		if err := utils.SyncDir(filepath.Dir(root.destination)); err != nil {
			return err
		}
		if err := utils.SyncDir(filepath.Dir(root.quarantine)); err != nil {
			return err
		}
	}
	return nil
}
