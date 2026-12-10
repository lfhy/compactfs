package authority

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/lfhy/compactfs/utils"
)

// AuthorityMigrationStagingRecovery binds one operator-driven staging
// quarantine to the source manifest that produced it. The source and
// incomplete staging directory are retained; only the staging directory's name
// changes.
type AuthorityMigrationStagingRecovery struct {
	Manifest            AuthorityMigrationManifest
	StagingDirectory    string
	QuarantineDirectory string
}

// QuarantineIncompleteAuthorityMigrationStaging preserves an interrupted
// pre-publish migration staging directory under an explicit, previously absent
// quarantine path. A regular prepare retry deliberately fails closed on any
// staging collision; this function gives operators a safe recovery action
// without deleting or inspecting-and-repairing the residue in place.
//
// Only an incomplete or invalid staging directory is moved: either a required
// file is absent, or a directory containing all three files does not validate
// as the exact publishable destination. A valid complete directory is left for
// the normal prepare path. The source is locked and re-read before the atomic
// rename, so a changed cut or manifest cannot archive bytes produced by a
// different migration. Both rename parents are synced when they differ. The
// source directory and destination path are never modified.
func QuarantineIncompleteAuthorityMigrationStaging(sourceDirectory, destinationDirectory string, destination EngineID, quarantineDirectory string) (AuthorityMigrationStagingRecovery, error) {
	var empty AuthorityMigrationStagingRecovery
	sourceDirectory, err := filepath.Abs(sourceDirectory)
	if err != nil {
		return empty, err
	}
	destinationDirectory, err = filepath.Abs(destinationDirectory)
	if err != nil {
		return empty, err
	}
	quarantineDirectory, err = filepath.Abs(quarantineDirectory)
	if err != nil {
		return empty, err
	}
	if err := validateAuthorityMigrationPaths("source", sourceDirectory, "destination", destinationDirectory); err != nil {
		return empty, err
	}
	if err := validateAuthorityMigrationPaths("source", sourceDirectory, "staging quarantine", quarantineDirectory); err != nil {
		return empty, err
	}
	if err := validateAuthorityMigrationPaths("destination", destinationDirectory, "staging quarantine", quarantineDirectory); err != nil {
		return empty, err
	}
	target := consensusEngine{ID: destination, Version: EngineVersionV1}
	if err := validatePlayableEngine(target); err != nil {
		return empty, err
	}

	// ExecuteAuthorityMigration holds this same source lock while it creates or
	// validates staging. Holding it here makes the incomplete-residue check and
	// rename one ordered operator action with respect to a concurrent prepare.
	release, err := lockAuthorityEngineDirectory(sourceDirectory)
	if err != nil {
		return empty, err
	}
	defer release()

	manifest, source, err := validateAuthorityMigrationSourceLocked(sourceDirectory, target)
	if err != nil {
		return empty, err
	}
	if info, statErr := os.Lstat(destinationDirectory); statErr == nil {
		return empty, fmt.Errorf("%w: destination already exists (%s); do not quarantine staging for a published destination", ErrMigrationMismatch, info.Mode())
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return empty, fmt.Errorf("%w: inspect destination: %v", ErrMigrationMismatch, statErr)
	}

	stagingDirectory := destinationDirectory + ".compactfs-migration-" + manifest.MigrationID
	info, err := os.Lstat(stagingDirectory)
	if errors.Is(err, os.ErrNotExist) {
		return empty, fmt.Errorf("%w: deterministic migration staging directory is absent", ErrMigrationMismatch)
	}
	if err != nil {
		return empty, fmt.Errorf("%w: inspect migration staging directory: %v", ErrMigrationMismatch, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return empty, fmt.Errorf("%w: migration staging path is not a regular directory", ErrMigrationMismatch)
	}
	incomplete, err := recoverableMigrationStagingDirectory(stagingDirectory, manifest, source, target)
	if err != nil {
		return empty, err
	}
	if !incomplete {
		return empty, fmt.Errorf("%w: migration staging directory is a complete valid destination; retry prepare instead of quarantining it", ErrMigrationMismatch)
	}
	if err := validateAuthorityMigrationPaths("staging", stagingDirectory, "staging quarantine", quarantineDirectory); err != nil {
		return empty, err
	}
	if existing, statErr := os.Lstat(quarantineDirectory); statErr == nil {
		return empty, fmt.Errorf("%w: staging quarantine directory already exists (%s)", ErrMigrationMismatch, existing.Mode())
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return empty, fmt.Errorf("%w: inspect staging quarantine directory: %v", ErrMigrationMismatch, statErr)
	}
	parent := filepath.Dir(quarantineDirectory)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return empty, err
	}
	if err := os.Rename(stagingDirectory, quarantineDirectory); err != nil {
		return empty, fmt.Errorf("%w: quarantine incomplete migration staging: %v", ErrMigrationMismatch, err)
	}
	for _, directory := range uniqueParentDirectories(stagingDirectory, quarantineDirectory) {
		if err := utils.SyncDir(directory); err != nil {
			return AuthorityMigrationStagingRecovery{Manifest: manifest, StagingDirectory: stagingDirectory, QuarantineDirectory: quarantineDirectory}, fmt.Errorf("%w: sync staging recovery parent %s: %v", ErrMigrationMismatch, directory, err)
		}
	}
	return AuthorityMigrationStagingRecovery{
		Manifest:            manifest,
		StagingDirectory:    stagingDirectory,
		QuarantineDirectory: quarantineDirectory,
	}, nil
}

func recoverableMigrationStagingDirectory(directory string, manifest AuthorityMigrationManifest, source, target consensusEngine) (bool, error) {
	allPresent := true
	for _, name := range []string{authorityDatabaseFileName, authorityMigrationFile, authorityEngineFile} {
		info, err := os.Lstat(filepath.Join(directory, name))
		if errors.Is(err, os.ErrNotExist) {
			allPresent = false
			continue
		}
		if err != nil {
			return false, fmt.Errorf("%w: inspect staged %s: %v", ErrMigrationMismatch, name, err)
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("%w: staged %s is not a regular file", ErrMigrationMismatch, name)
		}
	}
	if !allPresent {
		return true, nil
	}
	// All files can be present after a kill between publishing the marker and
	// manifest and committing the final bbolt migration stamp. Such a stage is
	// not publishable. Refuse only a directory that fully validates, because
	// normal prepare can consume that without operator intervention.
	if err := validateMigrationDestination(directory, manifest, source, target); err != nil {
		return true, nil
	}
	return false, nil
}

func uniqueParentDirectories(left, right string) []string {
	left, right = filepath.Dir(left), filepath.Dir(right)
	if left == right {
		return []string{left}
	}
	return []string{left, right}
}
