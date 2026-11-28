package authority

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
	authoritySnapshotImageArtifactFormat   = "compactfs-authority-snapshot-image-artifact"
	authoritySnapshotImageArtifactVersion  = uint32(1)
	authoritySnapshotImageArtifactFile     = "authority-snapshot-image.json"
	authoritySnapshotImagePayloadFile      = "authority-snapshot-image.cpfsaim"
	maxAuthoritySnapshotImageArtifactBytes = int64(64 << 10)
)

// AuthoritySnapshotImageArtifact is the durable sidecar for one CPFSAIM1
// payload. It binds the payload to the migration source cut, but it contains
// no consensus WAL, quorum proof, or fencing evidence.
type AuthoritySnapshotImageArtifact struct {
	Format        string          `json:"format"`
	FormatVersion uint32          `json:"format_version"`
	MigrationID   string          `json:"migration_id"`
	SourceDigest  string          `json:"source_digest"`
	Destination   MigrationEngine `json:"destination"`
	ImageSHA256   string          `json:"image_sha256"`
	ImageBytes    int64           `json:"image_bytes"`
	CreatedAt     string          `json:"created_at"`
}

// AuthoritySnapshotImageArtifactPath returns the durable sidecar path under
// an existing Authority staging directory.
func AuthoritySnapshotImageArtifactPath(directory string) string {
	return filepath.Join(directory, authoritySnapshotImageArtifactFile)
}

// AuthoritySnapshotImagePayloadPath returns the durable CPFSAIM1 payload path
// paired with AuthoritySnapshotImageArtifactPath.
func AuthoritySnapshotImagePayloadPath(directory string) string {
	return filepath.Join(directory, authoritySnapshotImagePayloadFile)
}

func validateAuthoritySnapshotImageArtifact(artifact AuthoritySnapshotImageArtifact, manifest AuthorityMigrationManifest, payload []byte) error {
	if err := manifest.validate(); err != nil {
		return err
	}
	if artifact.Format != authoritySnapshotImageArtifactFormat || artifact.FormatVersion != authoritySnapshotImageArtifactVersion {
		return fmt.Errorf("%w: unsupported snapshot image artifact", ErrMigrationMismatch)
	}
	if artifact.MigrationID != manifest.MigrationID || artifact.SourceDigest != manifest.SourceDigest || artifact.Destination != manifest.Destination {
		return fmt.Errorf("%w: snapshot image artifact is not bound to migration", ErrMigrationMismatch)
	}
	if len(payload) == 0 || int64(len(payload)) > MaxSnapshotBytes || artifact.ImageBytes != int64(len(payload)) {
		return fmt.Errorf("%w: snapshot image artifact byte count mismatch", ErrMigrationMismatch)
	}
	digest := AuthoritySnapshotImageSHA256(payload)
	if artifact.ImageSHA256 != digest {
		return fmt.Errorf("%w: snapshot image artifact digest mismatch", ErrMigrationMismatch)
	}
	created, err := time.Parse(time.RFC3339, artifact.CreatedAt)
	if err != nil || created.UTC().Format(time.RFC3339) != artifact.CreatedAt {
		return fmt.Errorf("%w: invalid snapshot image artifact timestamp", ErrMigrationMismatch)
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		return fmt.Errorf("%w: decode snapshot image artifact: %v", ErrMigrationMismatch, err)
	}
	if err := ValidateAuthoritySnapshotImageAtMigrationCut(image, manifest); err != nil {
		return err
	}
	return nil
}

func newAuthoritySnapshotImageArtifact(manifest AuthorityMigrationManifest, payload []byte, now time.Time) (AuthoritySnapshotImageArtifact, error) {
	artifact := AuthoritySnapshotImageArtifact{
		Format: authoritySnapshotImageArtifactFormat, FormatVersion: authoritySnapshotImageArtifactVersion,
		MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest,
		Destination: manifest.Destination, ImageSHA256: AuthoritySnapshotImageSHA256(payload),
		ImageBytes: int64(len(payload)), CreatedAt: now.UTC().Format(time.RFC3339),
	}
	if err := validateAuthoritySnapshotImageArtifact(artifact, manifest, payload); err != nil {
		return AuthoritySnapshotImageArtifact{}, err
	}
	return artifact, nil
}

// PublishAuthoritySnapshotImageArtifact persists a canonical CPFSAIM1 payload
// followed by its no-replace sidecar. Repeating the exact artifact is
// idempotent; any changed cut or bytes fail closed. The directory must already
// exist and is never created by this evidence writer.
func PublishAuthoritySnapshotImageArtifact(directory string, manifest AuthorityMigrationManifest, payload []byte, now time.Time) (AuthoritySnapshotImageArtifact, error) {
	var zero AuthoritySnapshotImageArtifact
	artifact, err := newAuthoritySnapshotImageArtifact(manifest, payload, now)
	if err != nil {
		return zero, err
	}
	directory, err = filepath.Abs(directory)
	if err != nil || directory == "." || directory == string(filepath.Separator) {
		return zero, fmt.Errorf("%w: invalid snapshot image artifact directory", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(directory); err != nil {
		return zero, err
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return zero, fmt.Errorf("%w: snapshot image artifact directory is not a regular directory", ErrMigrationMismatch)
	}
	payloadPath := AuthoritySnapshotImagePayloadPath(directory)
	artifactPath := AuthoritySnapshotImageArtifactPath(directory)
	if _, statErr := os.Lstat(artifactPath); statErr == nil {
		existing, existingPayload, loadErr := LoadAuthoritySnapshotImageArtifact(directory, manifest)
		if loadErr != nil {
			return zero, loadErr
		}
		if !bytes.Equal(existingPayload, payload) {
			return zero, fmt.Errorf("%w: snapshot image artifact already has different bytes", ErrMigrationFork)
		}
		return existing, nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return zero, statErr
	}
	if err := publishSnapshotImageFileNoReplace(payloadPath, payload); err != nil {
		return zero, err
	}
	raw, err := json.Marshal(artifact)
	if err != nil {
		return zero, err
	}
	if err := publishSnapshotImageFileNoReplace(artifactPath, raw); err != nil {
		return zero, err
	}
	return artifact, nil
}

func publishSnapshotImageFileNoReplace(path string, raw []byte) error {
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: snapshot image artifact path is not a regular file", ErrMigrationMismatch)
		}
		got, readErr := readHashiCorpRegularFile(path, MaxSnapshotBytes)
		if readErr != nil || !bytes.Equal(got, raw) {
			return fmt.Errorf("%w: snapshot image artifact already has different bytes", ErrMigrationFork)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	directory := filepath.Dir(path)
	tmp, err := os.CreateTemp(directory, ".authority-snapshot-image-*")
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
			got, readErr := readHashiCorpRegularFile(path, MaxSnapshotBytes)
			if readErr == nil && bytes.Equal(got, raw) {
				return nil
			}
		}
		return fmt.Errorf("%w: publish snapshot image artifact: %v", ErrMigrationMismatch, err)
	}
	return utils.SyncDir(directory)
}

// LoadAuthoritySnapshotImageArtifact reads and validates the sidecar and its
// CPFSAIM1 payload against the supplied migration manifest. It never creates,
// imports, or starts consensus state.
func LoadAuthoritySnapshotImageArtifact(directory string, manifest AuthorityMigrationManifest) (AuthoritySnapshotImageArtifact, []byte, error) {
	var artifact AuthoritySnapshotImageArtifact
	directory, err := filepath.Abs(directory)
	if err != nil || directory == "." || directory == string(filepath.Separator) {
		return artifact, nil, fmt.Errorf("%w: invalid snapshot image artifact directory", ErrMigrationMismatch)
	}
	if err := rejectHashiCorpStatePathSymlinks(directory); err != nil {
		return artifact, nil, err
	}
	raw, err := readHashiCorpRegularFile(AuthoritySnapshotImageArtifactPath(directory), maxAuthoritySnapshotImageArtifactBytes)
	if err != nil {
		return artifact, nil, fmt.Errorf("%w: read snapshot image artifact: %v", ErrMigrationMismatch, err)
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return artifact, nil, fmt.Errorf("%w: snapshot image artifact: %v", ErrMigrationMismatch, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&artifact); err != nil {
		return artifact, nil, fmt.Errorf("%w: decode snapshot image artifact: %v", ErrMigrationMismatch, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return artifact, nil, fmt.Errorf("%w: snapshot image artifact has trailing data", ErrMigrationMismatch)
	}
	canonical, err := json.Marshal(artifact)
	if err != nil || !bytes.Equal(raw, canonical) {
		return artifact, nil, fmt.Errorf("%w: snapshot image artifact is not canonical JSON", ErrMigrationMismatch)
	}
	payload, err := readHashiCorpRegularFile(AuthoritySnapshotImagePayloadPath(directory), MaxSnapshotBytes)
	if err != nil {
		return artifact, nil, fmt.Errorf("%w: read snapshot image payload: %v", ErrMigrationMismatch, err)
	}
	if err := validateAuthoritySnapshotImageArtifact(artifact, manifest, payload); err != nil {
		return artifact, nil, err
	}
	return artifact, payload, nil
}

// AuthoritySnapshotImageArtifactSHA256 returns the digest used by migration
// evidence and operator tooling. It excludes timestamps and covers the
// canonical sidecar identity plus payload digest.
func AuthoritySnapshotImageArtifactSHA256(artifact AuthoritySnapshotImageArtifact) string {
	raw, _ := json.Marshal(struct {
		MigrationID  string          `json:"migration_id"`
		SourceDigest string          `json:"source_digest"`
		Destination  MigrationEngine `json:"destination"`
		ImageSHA256  string          `json:"image_sha256"`
		ImageBytes   int64           `json:"image_bytes"`
	}{artifact.MigrationID, artifact.SourceDigest, artifact.Destination, artifact.ImageSHA256, artifact.ImageBytes})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
