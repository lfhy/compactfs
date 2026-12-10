package authority

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestQuarantineIncompleteAuthorityMigrationStaging(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	destination := filepath.Join(root, "destination")
	quarantine := filepath.Join(root, "staging-interrupted")
	a, err := Open(Config{
		Directory: source, ClusterID: "recover-migration-cluster", NodeID: "source", PeerNodeID: "peer-source",
		Incarnation: "recover-incarnation", Epoch: 12, Role: Leader,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := PlanAuthorityMigrationTo(source, EngineHashiCorpRaft, time.Date(2026, 12, 10, 9, 10, 11, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	sourceDB := filepath.Join(source, authorityDatabaseFileName)
	sourceBefore, err := os.ReadFile(sourceDB)
	if err != nil {
		t.Fatal(err)
	}
	staging := destination + ".compactfs-migration-" + manifest.MigrationID
	if err := os.MkdirAll(staging, 0o700); err != nil {
		t.Fatal(err)
	}
	residue := filepath.Join(staging, ".authority-db-migration-residue")
	if err := os.WriteFile(residue, bytes.Repeat([]byte{0x41}, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(staging, "operator-sentinel")
	if err := os.WriteFile(sentinel, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}

	recovered, err := QuarantineIncompleteAuthorityMigrationStaging(source, destination, EngineHashiCorpRaft, quarantine)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.Manifest != manifest || recovered.StagingDirectory != staging || recovered.QuarantineDirectory != quarantine {
		t.Fatalf("unexpected recovery identity: %+v", recovered)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recovery published destination: %v", err)
	}
	if _, err := os.Lstat(staging); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recovery retained staging path: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(quarantine, "operator-sentinel")); err != nil || string(got) != "preserve" {
		t.Fatalf("recovery changed archived sentinel: bytes=%q err=%v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(quarantine, ".authority-db-migration-residue")); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{0x41}, 4096)) {
		t.Fatalf("recovery changed staged residue: len=%d err=%v", len(got), err)
	}
	if got, err := os.ReadFile(sourceDB); err != nil || !bytes.Equal(got, sourceBefore) {
		t.Fatalf("recovery changed source database: err=%v equal=%t", err, bytes.Equal(got, sourceBefore))
	}
	quarantineBefore, err := os.ReadFile(filepath.Join(quarantine, "operator-sentinel"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := QuarantineIncompleteAuthorityMigrationStaging(source, destination, EngineHashiCorpRaft, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("repeated recovery error=%v want ErrMigrationMismatch", err)
	}
	if got, err := os.ReadFile(filepath.Join(quarantine, "operator-sentinel")); err != nil || !bytes.Equal(got, quarantineBefore) {
		t.Fatalf("repeated recovery changed quarantine: bytes=%q err=%v", got, err)
	}
	if err := os.MkdirAll(staging, 0o700); err != nil {
		t.Fatal(err)
	}
	retryResidue := filepath.Join(staging, "retry-residue")
	if err := os.WriteFile(retryResidue, []byte("do-not-overwrite-quarantine"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := QuarantineIncompleteAuthorityMigrationStaging(source, destination, EngineHashiCorpRaft, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("recovery over existing quarantine error=%v want ErrMigrationMismatch", err)
	}
	if got, err := os.ReadFile(retryResidue); err != nil || string(got) != "do-not-overwrite-quarantine" {
		t.Fatalf("recovery over existing quarantine changed new staging: bytes=%q err=%v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(quarantine, "operator-sentinel")); err != nil || !bytes.Equal(got, quarantineBefore) {
		t.Fatalf("recovery over existing quarantine changed archive: bytes=%q err=%v", got, err)
	}
	if err := os.RemoveAll(staging); err != nil {
		t.Fatal(err)
	}

	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatalf("prepare after staging recovery: %v", err)
	}
	validated, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft)
	if err != nil {
		t.Fatal(err)
	}
	if validated.MigrationID != manifest.MigrationID || validated.SourceDigest != manifest.SourceDigest {
		t.Fatalf("validated manifest drifted: want=%+v got=%+v", manifest, validated)
	}
}

func TestQuarantineIncompleteAuthorityMigrationStagingRefusesCompleteStage(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	destination := filepath.Join(root, "destination")
	quarantine := filepath.Join(root, "staging-interrupted")
	a, err := Open(Config{
		Directory: source, ClusterID: "recover-complete-cluster", NodeID: "source", PeerNodeID: "peer-source",
		Incarnation: "recover-complete-incarnation", Epoch: 13, Role: Leader,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := PlanAuthorityMigrationTo(source, EngineHashiCorpRaft, time.Date(2026, 12, 10, 9, 20, 21, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	staging := destination + ".compactfs-migration-" + manifest.MigrationID
	if _, err := ExecuteAuthorityMigration(source, staging, EngineHashiCorpRaft); err != nil {
		t.Fatalf("prepare complete staging fixture: %v", err)
	}
	if _, err := QuarantineIncompleteAuthorityMigrationStaging(source, destination, EngineHashiCorpRaft, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("complete staging quarantine error=%v want ErrMigrationMismatch", err)
	}
	if _, err := os.Stat(filepath.Join(staging, authorityDatabaseFileName)); err != nil {
		t.Fatalf("complete staging moved or removed: %v", err)
	}
	if _, err := os.Lstat(quarantine); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("complete staging created quarantine: %v", err)
	}
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatalf("normal prepare did not publish complete staging: %v", err)
	}
	if _, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
}

func TestQuarantineIncompleteAuthorityMigrationStagingArchivesInvalidPresentFiles(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	destination := filepath.Join(root, "destination")
	quarantine := filepath.Join(root, "staging-interrupted")
	a, err := Open(Config{
		Directory: source, ClusterID: "recover-invalid-cluster", NodeID: "source", PeerNodeID: "peer-source",
		Incarnation: "recover-invalid-incarnation", Epoch: 14, Role: Leader,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := PlanAuthorityMigrationTo(source, EngineHashiCorpRaft, time.Date(2026, 12, 10, 9, 30, 31, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	staging := destination + ".compactfs-migration-" + manifest.MigrationID
	if err := os.MkdirAll(staging, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{authorityDatabaseFileName, authorityMigrationFile, authorityEngineFile} {
		if err := os.WriteFile(filepath.Join(staging, name), []byte("interrupted-before-final-validation"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := QuarantineIncompleteAuthorityMigrationStaging(source, destination, EngineHashiCorpRaft, quarantine); err != nil {
		t.Fatalf("quarantine present but invalid staging: %v", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, authorityDatabaseFileName)); err != nil {
		t.Fatalf("invalid staging residue was not preserved: %v", err)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid staging recovery published destination: %v", err)
	}
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatalf("prepare after invalid staging recovery: %v", err)
	}
	if _, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
}
