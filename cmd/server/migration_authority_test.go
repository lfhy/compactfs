package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationAuthorityCLIParsesStrictPrepareAndRollback(t *testing.T) {
	root := t.TempDir()
	var prepare Command
	if err := prepare.Init("migration-authority", "prepare", "--config=",
		"--source", filepath.Join(root, "source"), "--destination", filepath.Join(root, "destination"),
		"--destination-engine", string(authority.EngineHashiCorpRaft), "--destination-version", "1"); err != nil {
		t.Fatal(err)
	}
	if prepare.migrationAuthority == nil || prepare.migrationAuthority.action != "prepare" {
		t.Fatalf("unexpected prepare command: %+v", prepare.migrationAuthority)
	}
	var rollback Command
	if err := rollback.Init("migration-authority", "rollback", "--config=",
		"--destination", filepath.Join(root, "destination"), "--quarantine", filepath.Join(root, "quarantine")); err != nil {
		t.Fatal(err)
	}
	if rollback.migrationAuthority == nil || rollback.migrationAuthority.action != "rollback" {
		t.Fatalf("unexpected rollback command: %+v", rollback.migrationAuthority)
	}
}

func TestMigrationAuthorityCLIRejectsMixedOrMissingArguments(t *testing.T) {
	root := t.TempDir()
	args := []string{"--config=", "--source", filepath.Join(root, "source"), "--destination", filepath.Join(root, "destination"), "--destination-engine", string(authority.EngineHashiCorpRaft), "--destination-version", "1"}
	var command Command
	if err := command.Init(append([]string{"migration-authority", "prepare"}, args...)...); err != nil {
		t.Fatal(err)
	}
	invalidPrepare := append([]string{"migration-authority", "prepare"}, args...)
	invalidPrepare = append(invalidPrepare, "--quarantine", filepath.Join(root, "quarantine"))
	if err := command.Init(invalidPrepare...); err == nil {
		t.Fatal("prepare accepted rollback-only quarantine")
	}
	if err := command.Init("migration-authority", "rollback", "--config=", "--destination", filepath.Join(root, "destination"), "--quarantine", filepath.Join(root, "quarantine"), "--destination-engine", string(authority.EngineHashiCorpRaft)); err == nil {
		t.Fatal("rollback accepted engine selection")
	}
	if err := command.Init("migration-authority", "prepare", "--config=", "--source", filepath.Join(root, "source"), "--destination", filepath.Join(root, "destination"), "--destination-engine", string(authority.EngineHashiCorpRaft), "--destination-version", "2"); err == nil {
		t.Fatal("unsupported engine version was accepted")
	}
	if err := command.Init("migration-authority", "rollback", "--config=", "--destination", filepath.Join(root, "destination")); err == nil {
		t.Fatal("rollback without quarantine was accepted")
	}
}

func TestMigrationAuthorityCLIPrepareIdempotentManifestDigestAndRollback(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	destination := filepath.Join(root, "destination")
	quarantine := filepath.Join(root, "quarantine")
	a, err := authority.Open(authority.Config{
		Directory: source, ClusterID: "migration-cli-cluster", NodeID: "source", PeerNodeID: "peer-source",
		Incarnation: "incarnation-1", Epoch: 7, Role: authority.Leader,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := authority.PlanAuthorityMigrationTo(source, authority.EngineHashiCorpRaft, time.Date(2026, 12, 2, 6, 7, 8, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}

	command := &migrationAuthorityCommand{action: "prepare", source: source, destination: destination, engine: string(authority.EngineHashiCorpRaft), version: uint64(authority.EngineVersionV1)}
	var first bytes.Buffer
	if err := command.run(&first); err != nil {
		t.Fatal(err)
	}
	var firstResult migrationAuthorityResult
	if err := json.Unmarshal(first.Bytes(), &firstResult); err != nil {
		t.Fatal(err)
	}
	if firstResult.Mode != "authority-directory-staging" || firstResult.WALConverted || firstResult.Manifest.MigrationID == "" || firstResult.MigrationID != firstResult.Manifest.MigrationID {
		t.Fatalf("unexpected prepare result: %+v", firstResult)
	}
	digest, err := migrationManifestSHA256ForCLI(firstResult.Manifest)
	if err != nil || firstResult.ManifestSHA256 != digest {
		t.Fatalf("manifest digest=%q computed=%q err=%v", firstResult.ManifestSHA256, digest, err)
	}
	if _, err := os.Stat(filepath.Join(destination, "authority.db")); err != nil {
		t.Fatalf("destination authority database missing: %v", err)
	}
	sentinel := filepath.Join(destination, "operator-sentinel")
	if err := os.WriteFile(sentinel, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}

	var retry bytes.Buffer
	if err := command.run(&retry); err != nil {
		t.Fatalf("idempotent prepare failed: %v", err)
	}
	var retryResult migrationAuthorityResult
	if err := json.Unmarshal(retry.Bytes(), &retryResult); err != nil {
		t.Fatal(err)
	}
	if retryResult.ManifestSHA256 != firstResult.ManifestSHA256 || retryResult.Manifest != firstResult.Manifest {
		t.Fatalf("retry result changed: first=%+v retry=%+v", firstResult, retryResult)
	}
	if got, err := os.ReadFile(sentinel); err != nil || string(got) != "preserve" {
		t.Fatalf("idempotent no-replace retry changed destination sentinel: bytes=%q err=%v", got, err)
	}

	rollback := &migrationAuthorityCommand{action: "rollback", destination: destination, quarantine: quarantine}
	var rolled bytes.Buffer
	if err := rollback.run(&rolled); err != nil {
		t.Fatal(err)
	}
	var rollbackResult migrationAuthorityResult
	if err := json.Unmarshal(rolled.Bytes(), &rollbackResult); err != nil {
		t.Fatal(err)
	}
	if !rollbackResult.Quarantined || rollbackResult.ManifestSHA256 != firstResult.ManifestSHA256 {
		t.Fatalf("unexpected rollback result: %+v", rollbackResult)
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination remains after rollback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, "authority.db")); err != nil {
		t.Fatalf("quarantine missing authority database: %v", err)
	}

	// No process was started and no WAL conversion was claimed by the CLI.
}
