package authority

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/utils"
	bolt "go.etcd.io/bbolt"
)

// ExecuteAuthorityMigration materializes a destination Authority directory
// from a published migration manifest. The source directory is opened only
// for locked, read-only inspection and is never modified. The destination is
// first built in a deterministic sibling staging directory; publishing it is
// one directory rename, so a crash leaves either the old source or a complete
// destination. A HashiCorp destination starts with no Raft state: its first
// StartHashiCorpRaft call may create an identity-bound static group only when
// the destination database carries the matching migration manifest and stamp.
// An arbitrary non-empty Authority history still requires an existing
// durable HashiCorp state directory.
//
// The caller must stop all source writers before invoking this function. The
// manifest is deliberately required to exist already; planning and execution
// are separate operator-visible steps.
func ExecuteAuthorityMigration(sourceDirectory, destinationDirectory string, destination EngineID) (AuthorityMigrationManifest, error) {
	var empty AuthorityMigrationManifest
	sourceDirectory, err := filepath.Abs(sourceDirectory)
	if err != nil {
		return empty, err
	}
	destinationDirectory, err = filepath.Abs(destinationDirectory)
	if err != nil {
		return empty, err
	}
	if err := validateAuthorityMigrationPaths("source", sourceDirectory, "destination", destinationDirectory); err != nil {
		return empty, err
	}
	target := consensusEngine{ID: destination, Version: EngineVersionV1}
	if err := validatePlayableEngine(target); err != nil {
		return empty, err
	}
	releaseSource, err := lockAuthorityEngineDirectory(sourceDirectory)
	if err != nil {
		return empty, err
	}
	defer func() {
		if releaseSource != nil {
			releaseSource()
		}
	}()
	manifest, exists, err := readAuthorityMigration(sourceDirectory)
	if err != nil {
		return empty, err
	}
	if !exists {
		return empty, fmt.Errorf("%w: execute requires a published migration manifest", ErrMigrationRequired)
	}
	if manifest.destinationEngine() != target {
		return empty, fmt.Errorf("%w: manifest destination %s/v%d, requested %s/v%d", ErrMigrationMismatch,
			manifest.Destination.Engine, manifest.Destination.Version, target.ID, target.Version)
	}
	identity, exists, err := readEngineIdentity(sourceDirectory)
	if err != nil {
		return empty, err
	}
	if !exists {
		return empty, fmt.Errorf("%w: source engine marker is missing", ErrMigrationMismatch)
	}
	source, err := identity.consensusEngine()
	if err != nil {
		return empty, err
	}
	if source != manifest.sourceEngine() {
		return empty, fmt.Errorf("%w: source marker differs from manifest", ErrMigrationMismatch)
	}
	status, err := readAuthorityStatus(filepath.Join(sourceDirectory, authorityDatabaseFileName))
	if err != nil {
		return empty, err
	}
	if err := validateStableMigrationStatus(status); err != nil {
		return empty, err
	}
	if !engineIndicatedByStatus(status, source) || migrationCutFromStatus(status, source) != manifest.Source {
		return empty, fmt.Errorf("%w: source database cut differs from manifest", ErrMigrationMismatch)
	}
	if err := inspectAuthorityDatabaseFile(sourceDirectory); err != nil {
		return empty, err
	}

	if info, statErr := os.Lstat(destinationDirectory); statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return empty, fmt.Errorf("%w: destination is not a regular directory", ErrMigrationMismatch)
		}
		// The source was inspected while its lock was held. Release it before
		// taking the existing destination lock so a reverse source/destination
		// invocation cannot form an ABBA wait. The pair helper reacquires both in
		// lexical path order and the source is fully revalidated below.
		releaseSource()
		releaseSource = nil
		releasePair, lockErr := lockAuthorityEngineDirectories(sourceDirectory, destinationDirectory)
		if lockErr != nil {
			return empty, lockErr
		}
		defer releasePair()
		manifest, source, err = validateAuthorityMigrationSourceLocked(sourceDirectory, target)
		if err != nil {
			return empty, err
		}
		if err := validateMigrationDestination(destinationDirectory, manifest, source, target); err != nil {
			return empty, err
		}
		return manifest, nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return empty, fmt.Errorf("%w: inspect destination: %v", ErrMigrationMismatch, statErr)
	}
	parent := filepath.Dir(destinationDirectory)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return empty, err
	}
	stage := destinationDirectory + ".compactfs-migration-" + manifest.MigrationID
	if info, statErr := os.Lstat(stage); statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return empty, fmt.Errorf("%w: migration staging path is not a regular directory", ErrMigrationMismatch)
		}
		if err := validateMigrationDestination(stage, manifest, source, target); err != nil {
			return empty, err
		}
	} else if errors.Is(statErr, os.ErrNotExist) {
		if err := os.Mkdir(stage, 0700); err != nil {
			return empty, fmt.Errorf("%w: create migration staging directory: %v", ErrMigrationMismatch, err)
		}
		if err := copyRegularFile(filepath.Join(sourceDirectory, authorityDatabaseFileName), filepath.Join(stage, authorityDatabaseFileName)); err != nil {
			return empty, err
		}
		if err := writeEngineIdentity(stage, engineIdentityFor(source), nil); err != nil {
			return empty, err
		}
		if err := publishAuthorityMigration(stage, manifest, nil); err != nil {
			return empty, err
		}
		if err := applyMigrationStamp(filepath.Join(stage, authorityDatabaseFileName), manifest, source, target); err != nil {
			return empty, err
		}
		if err := utils.SyncDir(stage); err != nil {
			return empty, err
		}
	} else {
		return empty, fmt.Errorf("%w: inspect migration staging path: %v", ErrMigrationMismatch, statErr)
	}
	if err := os.Rename(stage, destinationDirectory); err != nil {
		return empty, fmt.Errorf("%w: publish migration destination: %v", ErrMigrationMismatch, err)
	}
	if err := utils.SyncDir(parent); err != nil {
		return empty, fmt.Errorf("%w: sync migration destination parent: %v", ErrMigrationMismatch, err)
	}
	return manifest, nil
}

// ValidatePreparedAuthorityMigration rechecks both sides of an offline
// migration after the destination executor has finished. It does not publish
// the destination engine marker and it does not authorize a writer; callers
// must still fence the old service and perform the external configuration
// switch. Reading the source again closes the gap where a previously planned
// cut or manifest was replaced before a bundle was validated.
func ValidatePreparedAuthorityMigration(sourceDirectory, destinationDirectory string, destination EngineID) (AuthorityMigrationManifest, error) {
	var empty AuthorityMigrationManifest
	sourceDirectory, err := filepath.Abs(sourceDirectory)
	if err != nil {
		return empty, err
	}
	destinationDirectory, err = filepath.Abs(destinationDirectory)
	if err != nil {
		return empty, err
	}
	if err := validateAuthorityMigrationPaths("source", sourceDirectory, "destination", destinationDirectory); err != nil {
		return empty, err
	}
	target := consensusEngine{ID: destination, Version: EngineVersionV1}
	if err := validatePlayableEngine(target); err != nil {
		return empty, err
	}
	release, err := lockAuthorityEngineDirectories(sourceDirectory, destinationDirectory)
	if err != nil {
		return empty, err
	}
	defer release()
	manifest, source, err := validateAuthorityMigrationSourceLocked(sourceDirectory, target)
	if err != nil {
		return empty, err
	}
	if err := validateMigrationDestination(destinationDirectory, manifest, source, target); err != nil {
		return empty, err
	}
	return manifest, nil
}

// ValidateAuthorityMigrationSource rechecks the published migration manifest
// and stable source database cut without requiring a prepared destination.
// HashiCorp first-start roots intentionally contain only migration and target
// manifests; their local authority.db is created by the target process.
func ValidateAuthorityMigrationSource(sourceDirectory string, destination EngineID) (AuthorityMigrationManifest, error) {
	var empty AuthorityMigrationManifest
	sourceDirectory, err := filepath.Abs(sourceDirectory)
	if err != nil {
		return empty, err
	}
	if err := rejectAuthorityMigrationPathSymlinks(sourceDirectory); err != nil {
		return empty, fmt.Errorf("%w: source path: %v", ErrMigrationMismatch, err)
	}
	target := consensusEngine{ID: destination, Version: EngineVersionV1}
	if err := validatePlayableEngine(target); err != nil {
		return empty, err
	}
	release, err := lockAuthorityEngineDirectory(sourceDirectory)
	if err != nil {
		return empty, err
	}
	defer release()
	manifest, _, err := validateAuthorityMigrationSourceLocked(sourceDirectory, target)
	return manifest, err
}

func validateAuthorityMigrationSourceLocked(sourceDirectory string, target consensusEngine) (AuthorityMigrationManifest, consensusEngine, error) {
	var empty AuthorityMigrationManifest
	manifest, exists, err := readAuthorityMigration(sourceDirectory)
	if err != nil {
		return empty, consensusEngine{}, err
	}
	if !exists {
		return empty, consensusEngine{}, fmt.Errorf("%w: source has no published migration manifest", ErrMigrationRequired)
	}
	if manifest.destinationEngine() != target {
		return empty, consensusEngine{}, fmt.Errorf("%w: manifest destination %s/v%d, requested %s/v%d", ErrMigrationMismatch,
			manifest.Destination.Engine, manifest.Destination.Version, target.ID, target.Version)
	}
	identity, exists, err := readEngineIdentity(sourceDirectory)
	if err != nil {
		return empty, consensusEngine{}, err
	}
	if !exists {
		return empty, consensusEngine{}, fmt.Errorf("%w: source engine marker is missing", ErrMigrationMismatch)
	}
	source, err := identity.consensusEngine()
	if err != nil {
		return empty, consensusEngine{}, err
	}
	if source != manifest.sourceEngine() {
		return empty, consensusEngine{}, fmt.Errorf("%w: source marker differs from manifest", ErrMigrationMismatch)
	}
	if err := inspectAuthorityDatabaseFile(sourceDirectory); err != nil {
		return empty, consensusEngine{}, err
	}
	status, err := readAuthorityStatus(filepath.Join(sourceDirectory, authorityDatabaseFileName))
	if err != nil {
		return empty, consensusEngine{}, err
	}
	if err := validateStableMigrationStatus(status); err != nil {
		return empty, consensusEngine{}, err
	}
	if !engineIndicatedByStatus(status, source) || migrationCutFromStatus(status, source) != manifest.Source {
		return empty, consensusEngine{}, fmt.Errorf("%w: source database cut differs from manifest", ErrMigrationMismatch)
	}
	return manifest, source, nil
}

// ValidatePreparedAuthorityMigrationWithSnapshotImage performs the ordinary
// prepared-directory preflight and then requires a durable CPFSAIM1 artifact
// bound to the same migration source cut. It returns the validated neutral
// payload for a future engine-specific staging executor; it does not create a
// Raft WAL, import native state, fence a writer, or publish either directory.
func ValidatePreparedAuthorityMigrationWithSnapshotImage(sourceDirectory, destinationDirectory string, destination EngineID, imageDirectory string) (AuthorityMigrationManifest, []byte, error) {
	manifest, err := ValidatePreparedAuthorityMigration(sourceDirectory, destinationDirectory, destination)
	if err != nil {
		return AuthorityMigrationManifest{}, nil, err
	}
	_, payload, err := LoadAuthoritySnapshotImageArtifact(imageDirectory, manifest)
	if err != nil {
		return AuthorityMigrationManifest{}, nil, err
	}
	return manifest, payload, nil
}

// ValidateQuarantinedAuthorityMigration rechecks a prepared destination that
// has already been renamed into a quarantine directory. It deliberately does
// not read the source directory: after a completed rollback an operator may
// restart the source engine and advance its cut, which must not invalidate the
// preserved quarantined bytes. The check still binds the local engine marker,
// published manifest, stable database cut and migration stamp to each other so
// that a missing destination can only be reported as rolled back when its
// destination bytes survived the rename.
func ValidateQuarantinedAuthorityMigration(quarantineDirectory string) (AuthorityMigrationManifest, error) {
	var empty AuthorityMigrationManifest
	quarantineDirectory, err := filepath.Abs(quarantineDirectory)
	if err != nil {
		return empty, err
	}
	if err := rejectAuthorityMigrationPathSymlinks(quarantineDirectory); err != nil {
		return empty, fmt.Errorf("%w: quarantine path: %v", ErrMigrationMismatch, err)
	}
	release, err := lockAuthorityEngineDirectory(quarantineDirectory)
	if err != nil {
		return empty, err
	}
	defer release()
	manifest, exists, err := readAuthorityMigration(quarantineDirectory)
	if err != nil {
		return empty, err
	}
	if !exists {
		return empty, fmt.Errorf("%w: quarantined destination has no migration manifest", ErrMigrationRequired)
	}
	if err := validateMigrationDestination(quarantineDirectory, manifest, manifest.sourceEngine(), manifest.destinationEngine()); err != nil {
		return empty, err
	}
	return manifest, nil
}

func copyRegularFile(source, destination string) error {
	info, err := os.Lstat(source)
	if err != nil {
		return fmt.Errorf("%w: inspect source database: %v", ErrMigrationMismatch, err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: source database is not a regular file", ErrMigrationMismatch)
	}
	in, err := os.Open(source)
	if err != nil {
		return fmt.Errorf("%w: open source database: %v", ErrMigrationMismatch, err)
	}
	defer in.Close()
	temporary, err := os.CreateTemp(filepath.Dir(destination), ".authority-db-migration-*")
	if err != nil {
		return fmt.Errorf("%w: create destination database: %v", ErrMigrationMismatch, err)
	}
	tempName := temporary.Name()
	defer func() { _ = os.Remove(tempName) }()
	if err := temporary.Chmod(0600); err != nil {
		_ = temporary.Close()
		return err
	}
	_, copyErr := io.Copy(temporary, in)
	syncErr := temporary.Sync()
	closeErr := temporary.Close()
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		return fmt.Errorf("%w: copy authority database: %v", ErrMigrationMismatch, err)
	}
	if err := os.Rename(tempName, destination); err != nil {
		return fmt.Errorf("%w: publish destination database: %v", ErrMigrationMismatch, err)
	}
	return nil
}

func applyMigrationStamp(path string, manifest AuthorityMigrationManifest, source, destination consensusEngine) error {
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return fmt.Errorf("%w: open destination database: %v", ErrMigrationMismatch, err)
	}
	updateErr := db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(stateBucket)
		if bucket == nil {
			return errors.New("missing authority state bucket")
		}
		var status Status
		if err := json.Unmarshal(bucket.Get(stateKey), &status); err != nil {
			return err
		}
		if !engineIndicatedByStatus(status, source) || migrationCutFromStatus(status, source) != manifest.Source {
			return fmt.Errorf("source status differs from manifest")
		}
		if existing := tx.Bucket([]byte(migrationStampBucket)); existing != nil && existing.Get([]byte(migrationStampKey)) != nil {
			return fmt.Errorf("migration stamp already exists")
		}
		status.Consensus = consensusStatus(destination)
		if err := putState(tx, status); err != nil {
			return err
		}
		stamp := migrationStamp{Format: migrationStampFormat, FormatVersion: migrationStampFormatVer,
			MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest,
			Destination: manifest.Destination}
		raw, err := json.Marshal(stamp)
		if err != nil {
			return err
		}
		bucket, err = tx.CreateBucketIfNotExists([]byte(migrationStampBucket))
		if err != nil {
			return err
		}
		return bucket.Put([]byte(migrationStampKey), raw)
	})
	syncErr := db.Sync()
	closeErr := db.Close()
	if err := errors.Join(updateErr, syncErr, closeErr); err != nil {
		return fmt.Errorf("%w: publish migration stamp: %v", ErrMigrationMismatch, err)
	}
	return utils.SyncDir(filepath.Dir(path))
}

func validateMigrationDestination(directory string, manifest AuthorityMigrationManifest, source, destination consensusEngine) error {
	identity, exists, err := readEngineIdentity(directory)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: migration destination marker is missing", ErrMigrationMismatch)
	}
	marker, err := identity.consensusEngine()
	if err != nil {
		return err
	}
	if marker != source && marker != destination {
		return fmt.Errorf("%w: migration destination marker is %s/v%d", ErrMigrationMismatch, marker.ID, marker.Version)
	}
	got, exists, err := readAuthorityMigration(directory)
	if err != nil {
		return err
	}
	if !exists || !sameMigrationIdentity(got, manifest) {
		return fmt.Errorf("%w: migration destination manifest differs", ErrMigrationMismatch)
	}
	status, stamp, err := readAuthorityStatusAndStamp(filepath.Join(directory, authorityDatabaseFileName))
	if err != nil {
		return err
	}
	if err := validateStableMigrationStatus(status); err != nil {
		return err
	}
	if !engineIndicatedByStatus(status, destination) || migrationCutFromStatus(status, source) != manifest.Source {
		return fmt.Errorf("%w: migration destination database is not at the source cut", ErrMigrationMismatch)
	}
	wantStamp := migrationStamp{Format: migrationStampFormat, FormatVersion: migrationStampFormatVer,
		MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest, Destination: manifest.Destination}
	if stamp != wantStamp {
		return fmt.Errorf("%w: migration destination stamp differs", ErrMigrationMismatch)
	}
	return nil
}

// RollbackAuthorityMigration quarantines a prepared destination directory
// without deleting it. The source directory remains available at its original
// path, so switching the stopped service back to that path does not require
// rewriting an engine marker or reusing a consumed migration manifest.
// Both paths must be offline; the destination lock and directory rename make
// the quarantine operation atomic within one filesystem.
func RollbackAuthorityMigration(destinationDirectory, quarantineDirectory string) (AuthorityMigrationManifest, error) {
	var empty AuthorityMigrationManifest
	destinationDirectory, err := filepath.Abs(destinationDirectory)
	if err != nil {
		return empty, err
	}
	quarantineDirectory, err = filepath.Abs(quarantineDirectory)
	if err != nil {
		return empty, err
	}
	if err := validateAuthorityMigrationPaths("destination", destinationDirectory, "quarantine", quarantineDirectory); err != nil {
		return empty, err
	}
	release, err := lockAuthorityEngineDirectory(destinationDirectory)
	if err != nil {
		return empty, err
	}
	defer release()
	manifest, exists, err := readAuthorityMigration(destinationDirectory)
	if err != nil {
		return empty, err
	}
	if !exists {
		return empty, fmt.Errorf("%w: destination has no migration manifest", ErrMigrationRequired)
	}
	if err := validateMigrationDestination(destinationDirectory, manifest, manifest.sourceEngine(), manifest.destinationEngine()); err != nil {
		return empty, err
	}
	if info, statErr := os.Lstat(quarantineDirectory); statErr == nil {
		return empty, fmt.Errorf("%w: quarantine directory already exists (%s)", ErrMigrationMismatch, info.Mode())
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return empty, fmt.Errorf("%w: inspect quarantine directory: %v", ErrMigrationMismatch, statErr)
	}
	parent := filepath.Dir(quarantineDirectory)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return empty, err
	}
	if err := os.Rename(destinationDirectory, quarantineDirectory); err != nil {
		return empty, fmt.Errorf("%w: quarantine migration destination: %v", ErrMigrationMismatch, err)
	}
	if err := utils.SyncDir(parent); err != nil {
		return empty, fmt.Errorf("%w: sync quarantine parent: %v", ErrMigrationMismatch, err)
	}
	return manifest, nil
}

func validateAuthorityMigrationPaths(leftLabel, left, rightLabel, right string) error {
	for _, path := range []struct {
		label string
		value string
	}{{leftLabel, left}, {rightLabel, right}} {
		if err := rejectAuthorityMigrationPathSymlinks(path.value); err != nil {
			return fmt.Errorf("%w: %s path: %v", ErrMigrationMismatch, path.label, err)
		}
	}
	if pathsOverlapEither(left, right) {
		return fmt.Errorf("%w: %s and %s directories overlap", ErrMigrationMismatch, leftLabel, rightLabel)
	}
	return nil
}

func rejectAuthorityMigrationPathSymlinks(path string) error {
	for current := filepath.Clean(path); ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%s contains symlink ancestor %s", path, current)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("inspect %s: %v", current, err)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
	}
}
