package authority

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAuthoritySnapshotImageArtifactRoundTripAndIdempotence(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	manifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	directory := t.TempDir()
	now := time.Date(2026, 11, 28, 1, 2, 3, 0, time.UTC)
	want, err := PublishAuthoritySnapshotImageArtifact(directory, manifest, payload, now)
	if err != nil {
		t.Fatal(err)
	}
	if got, loaded, err := LoadAuthoritySnapshotImageArtifact(directory, manifest); err != nil {
		t.Fatal(err)
	} else if got != want || !bytes.Equal(loaded, payload) {
		t.Fatalf("artifact round trip mismatch: got=%+v payload=%d", got, len(loaded))
	}
	retry, err := PublishAuthoritySnapshotImageArtifact(directory, manifest, payload, now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if retry != want {
		t.Fatalf("idempotent retry changed artifact: got=%+v want=%+v", retry, want)
	}
	if got := AuthoritySnapshotImageArtifactSHA256(want); got == "" {
		t.Fatal("artifact digest is empty")
	}
}

func TestAuthoritySnapshotImageArtifactRejectsConflictsAndTampering(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	manifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	directory := t.TempDir()
	if _, err := PublishAuthoritySnapshotImageArtifact(directory, manifest, payload, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	changedImage := cloneAuthoritySnapshotImage(image)
	changedImage.Domains[0].Payload = append(changedImage.Domains[0].Payload, byte('x'))
	changed := encodeNeutralImageForTest(t, changedImage)
	if _, err := PublishAuthoritySnapshotImageArtifact(directory, manifest, changed, time.Now().UTC()); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("changed payload was not rejected as fork: %v", err)
	}
	if err := os.WriteFile(AuthoritySnapshotImageArtifactPath(directory), []byte(`{"format":"compactfs-authority-snapshot-image-artifact"} trailing`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadAuthoritySnapshotImageArtifact(directory, manifest); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("malformed sidecar was accepted: %v", err)
	}
}

func TestAuthoritySnapshotImageArtifactRejectsManifestDrift(t *testing.T) {
	image := neutralSnapshotImageFixture(t)
	manifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	directory := t.TempDir()
	if _, err := PublishAuthoritySnapshotImageArtifact(directory, manifest, payload, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	drifted := manifest
	drifted.Source.HeadHash = "00000000000000000000000000000000"
	if _, _, err := LoadAuthoritySnapshotImageArtifact(directory, drifted); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("drifted manifest was accepted: %v", err)
	}
}

func TestAuthoritySnapshotImageArtifactRejectsSymlinkedDirectory(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	link := filepath.Join(root, "staging")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	image := neutralSnapshotImageFixture(t)
	manifest := migrationManifestForSnapshotImage(t, image)
	payload := encodeNeutralImageForTest(t, image)
	if _, err := PublishAuthoritySnapshotImageArtifact(link, manifest, payload, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked artifact directory was accepted: %v", err)
	}
	if _, err := os.Stat(AuthoritySnapshotImagePayloadPath(outside)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("symlink target was modified: %v", err)
	}
}
