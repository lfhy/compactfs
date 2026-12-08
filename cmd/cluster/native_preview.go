package clusterruntime

// Native preview and snapshot-domain materialization are the pre-fence half
// of the production ordering problem: the source Authority must durably record
// the native migration identity while the native databases are still open, but
// the ordinary plan deliberately requires those databases to be stopped and
// exclusively lockable. A preview runs inside the owner Files.Quiesce barrier
// and hashes the same files without taking their locks; the later stopped
// plan must reproduce the identical manifest ID. Nothing here writes a
// database, starts Raft, grants serving or weakens the stopped-source locks.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

// PreviewNativeMigration computes the canonical native manifest and its
// identity from files that are already protected by a stronger barrier. It
// does not lock the sources, publish a manifest or write any member data. The
// caller must be inside the same barrier that installs the Authority fence;
// the preview's Source must equal that fence source.
func PreviewNativeMigration(cut NativeMigrationCut, specs []NativeMigrationDomainSpec, now time.Time) (NativeMigrationManifest, []byte, error) {
	var manifest NativeMigrationManifest
	if err := validateNativeCut(cut); err != nil {
		return manifest, nil, err
	}
	domains, err := inspectNativeSourcesUnlocked(specs)
	if err != nil {
		return manifest, nil, err
	}
	manifest = NativeMigrationManifest{
		Format: nativeMigrationFormat, FormatVersion: nativeMigrationVersion,
		Source: cut, Domains: domains, CreatedAt: now.UTC().Format(time.RFC3339),
		Phase: nativeMigrationPhasePlan,
	}
	manifest.MigrationID = nativeMigrationID(manifest)
	if err := validateNativeManifest(manifest); err != nil {
		return NativeMigrationManifest{}, nil, err
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return NativeMigrationManifest{}, nil, fmt.Errorf("%w: encode native manifest: %v", ErrNativeMigration, err)
	}
	return manifest, raw, nil
}

// MaterializeMigrationSnapshotDomain writes one Authority snapshot-domain
// payload from an authenticated source capture into the exact file a later
// native plan will hash. Snapshot domains such as writerlease have no live
// database file, so the operator must materialize them before the preview
// fence. The write is 0600, no-replace and directory-synced; an existing
// identical file is idempotent and a different file fails closed.
func MaterializeMigrationSnapshotDomain(capturePath, domain, outputPath string) error {
	normalizedCapture, err := filepath.Abs(capturePath)
	if err != nil {
		return fmt.Errorf("%w: invalid source capture path", ErrNativeMigration)
	}
	capture, err := clusterauthority.LoadMigrationSourceCapture(normalizedCapture)
	if err != nil {
		return fmt.Errorf("%w: load source capture: %v", ErrNativeMigration, err)
	}
	image, err := clusterauthority.DecodeAuthoritySnapshotImage(capture.SourceImage)
	if err != nil {
		return fmt.Errorf("%w: decode source image: %v", ErrNativeMigration, err)
	}
	var payload []byte
	found := false
	for _, snapshot := range image.Domains {
		if snapshot.Domain == domain {
			payload = append([]byte(nil), snapshot.Payload...)
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("%w: source image has no snapshot domain %q", ErrNativeMigration, domain)
	}
	return publishMigrationSnapshotDomain(outputPath, payload)
}

// publishMigrationSnapshotDomain publishes one bounded domain payload with
// 0600 permissions, no-replace hard-link publication and a directory sync. It
// is split out so the publication discipline can be tested without constructing
// a full authenticated capture image.
func publishMigrationSnapshotDomain(outputPath string, payload []byte) error {
	output, err := filepath.Abs(outputPath)
	if err != nil {
		return fmt.Errorf("%w: invalid materialized domain path", ErrNativeMigration)
	}
	if err := rejectNativeMigrationPathSymlinks(output); err != nil {
		return fmt.Errorf("%w: materialized domain path: %v", ErrNativeMigration, err)
	}
	parent := filepath.Dir(output)
	info, err := os.Stat(parent)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("%w: materialized domain parent is not a directory", ErrNativeMigration)
	}
	if existing, statErr := os.Lstat(output); statErr == nil {
		if !existing.Mode().IsRegular() || existing.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: materialized domain path is not a regular file", ErrNativeMigration)
		}
		got, readErr := os.ReadFile(output)
		if readErr != nil {
			return fmt.Errorf("%w: read existing materialized domain: %v", ErrNativeMigration, readErr)
		}
		if !bytes.Equal(got, payload) {
			return fmt.Errorf("%w: materialized domain already has different bytes", ErrNativeMigration)
		}
		return nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("%w: inspect materialized domain: %v", ErrNativeMigration, statErr)
	}
	temporary, err := os.CreateTemp(parent, ".compactfs-native-snapshot-*")
	if err != nil {
		return fmt.Errorf("%w: create materialized domain: %v", ErrNativeMigration, err)
	}
	name := temporary.Name()
	defer func() { _ = os.Remove(name) }()
	if err := temporary.Chmod(0o600); err == nil {
		_, err = temporary.Write(payload)
	}
	if err == nil {
		err = temporary.Sync()
	}
	err = errors.Join(err, temporary.Close())
	if err != nil {
		return fmt.Errorf("%w: write materialized domain: %v", ErrNativeMigration, err)
	}
	if err := os.Link(name, output); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: publish materialized domain: %v", ErrNativeMigration, err)
		}
		existing, readErr := os.ReadFile(output)
		if readErr != nil {
			return fmt.Errorf("%w: read concurrently published materialized domain: %v", ErrNativeMigration, readErr)
		}
		if !bytes.Equal(existing, payload) {
			return fmt.Errorf("%w: materialized domain was concurrently published with different bytes", ErrNativeMigration)
		}
		return nil
	}
	if err := utils.SyncDir(parent); err != nil {
		return fmt.Errorf("%w: persist materialized domain: %v", ErrNativeMigration, err)
	}
	return nil
}
