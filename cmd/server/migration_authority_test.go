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

// TestMigrationAuthorityPrepareAndRollbackFailClosed covers the offline
// executor's operator-facing failure boundaries: a re-run against an existing
// staging directory, an engine mismatch, a truncated prepared database and a
// tampered manifest must all fail before replacing or quarantining anything.
func TestMigrationAuthorityPrepareAndRollbackFailClosed(t *testing.T) {
	newFixture := func(t *testing.T) (string, string, string, authority.AuthorityMigrationManifest) {
		t.Helper()
		root := t.TempDir()
		source := filepath.Join(root, "source")
		a, err := authority.Open(authority.Config{
			Directory: source, ClusterID: "migration-cli-fail-closed", NodeID: "source", PeerNodeID: "peer-source",
			Incarnation: "incarnation-1", Epoch: 9, Role: authority.Leader,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		manifest, err := authority.PlanAuthorityMigrationTo(source, authority.EngineHashiCorpRaft, time.Date(2026, 12, 2, 6, 7, 8, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		return source, filepath.Join(root, "destination"), filepath.Join(root, "quarantine"), manifest
	}
	prepare := func(t *testing.T, source, destination, engine string) (migrationAuthorityResult, error) {
		t.Helper()
		var output bytes.Buffer
		err := (&migrationAuthorityCommand{action: "prepare", source: source, destination: destination, engine: engine, version: uint64(authority.EngineVersionV1)}).run(&output)
		var result migrationAuthorityResult
		if err == nil {
			if decodeErr := json.Unmarshal(output.Bytes(), &result); decodeErr != nil {
				t.Fatalf("decode prepare result: %v", decodeErr)
			}
		}
		return result, err
	}
	rollback := func(destination, quarantine string) error {
		var output bytes.Buffer
		return (&migrationAuthorityCommand{action: "rollback", destination: destination, quarantine: quarantine}).run(&output)
	}

	t.Run("staging collision preserves destination and source", func(t *testing.T) {
		source, destination, _, manifest := newFixture(t)
		sourceDB := filepath.Join(source, "authority.db")
		before, err := os.ReadFile(sourceDB)
		if err != nil {
			t.Fatal(err)
		}
		stage := destination + ".compactfs-migration-" + manifest.MigrationID
		if err := os.MkdirAll(stage, 0o700); err != nil {
			t.Fatal(err)
		}
		sentinel := filepath.Join(stage, "operator-sentinel")
		if err := os.WriteFile(sentinel, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := prepare(t, source, destination, string(authority.EngineHashiCorpRaft)); err == nil {
			t.Fatal("prepare accepted a pre-existing staging collision")
		}
		if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("staging collision published destination: %v", err)
		}
		if got, err := os.ReadFile(sentinel); err != nil || string(got) != "keep" {
			t.Fatalf("staging collision consumed sentinel: bytes=%q err=%v", got, err)
		}
		if after, err := os.ReadFile(sourceDB); err != nil || !bytes.Equal(before, after) {
			t.Fatalf("staging collision changed source database: err=%v equal=%t", err, bytes.Equal(before, after))
		}
	})

	t.Run("engine mismatch creates no destination", func(t *testing.T) {
		source, destination, _, _ := newFixture(t)
		if _, err := prepare(t, source, destination, string(authority.EngineWeightedRaft)); err == nil {
			t.Fatal("prepare accepted an engine that differs from the manifest")
		}
		if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("engine mismatch published destination: %v", err)
		}
	})

	t.Run("corrupted destination database is not quarantined", func(t *testing.T) {
		source, destination, quarantine, _ := newFixture(t)
		if _, err := prepare(t, source, destination, string(authority.EngineHashiCorpRaft)); err != nil {
			t.Fatal(err)
		}
		db := filepath.Join(destination, "authority.db")
		file, err := os.OpenFile(db, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(bytes.Repeat([]byte{0xff}, 8192), 0); err != nil {
			file.Close()
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rollback(destination, quarantine); err == nil {
			t.Fatal("rollback accepted a prepared database with corrupted meta pages")
		}
		if _, err := os.Stat(destination); err != nil {
			t.Fatalf("failed rollback removed or moved destination: %v", err)
		}
		if _, err := os.Stat(quarantine); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed rollback created quarantine: %v", err)
		}
	})

	t.Run("tampered destination manifest is not quarantined", func(t *testing.T) {
		source, destination, quarantine, _ := newFixture(t)
		if _, err := prepare(t, source, destination, string(authority.EngineHashiCorpRaft)); err != nil {
			t.Fatal(err)
		}
		manifestPath := filepath.Join(destination, "authority-migration.json")
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, append(data, ' '), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := rollback(destination, quarantine); err == nil {
			t.Fatal("rollback accepted a tampered migration manifest")
		}
		if _, err := os.Stat(destination); err != nil {
			t.Fatalf("failed rollback removed or moved tampered destination: %v", err)
		}
		if _, err := os.Stat(quarantine); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed rollback created quarantine: %v", err)
		}
	})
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
