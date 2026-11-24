package authority

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestExecuteAuthorityMigrationKeepsSourceAndPublishesIndependentDestination(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 24, 4, 5, 6, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "authority-destination")
	got, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft)
	if err != nil {
		t.Fatal(err)
	}
	if !sameMigrationIdentity(got, manifest) {
		t.Fatalf("manifest=%+v want=%+v", got, manifest)
	}
	sourceMarker, exists, err := readEngineIdentity(source)
	if err != nil || !exists {
		t.Fatalf("source marker: %v %t", err, exists)
	}
	if sourceMarker.Engine != EnginePairedAuthority {
		t.Fatalf("source marker changed to %q", sourceMarker.Engine)
	}
	sourceStatus, err := readAuthorityStatus(filepath.Join(source, authorityDatabaseFileName))
	if err != nil {
		t.Fatal(err)
	}
	if sourceStatus.Consensus != "" {
		t.Fatalf("source consensus changed to %q", sourceStatus.Consensus)
	}
	destinationStatus, stamp, err := readAuthorityStatusAndStamp(filepath.Join(destination, authorityDatabaseFileName))
	if err != nil {
		t.Fatal(err)
	}
	if destinationStatus.Consensus != string(EngineHashiCorpRaft) || stamp.MigrationID != manifest.MigrationID {
		t.Fatalf("destination status=%+v stamp=%+v", destinationStatus, stamp)
	}
	if _, err := os.Stat(filepath.Join(destination, "raft")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination unexpectedly contains weighted raft state: %v", err)
	}
	if err := ensureConsensusEngineOwnership(destination, hashicorpConsensusEngine, nil); err != nil {
		t.Fatalf("destination marker gate: %v", err)
	}
	marker, _, err := readEngineIdentity(destination)
	if err != nil || marker.Engine != EngineHashiCorpRaft {
		t.Fatalf("destination marker after gate=%+v err=%v", marker, err)
	}
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatalf("idempotent execution: %v", err)
	}
}

func TestValidatePreparedAuthorityMigrationRechecksBothDirectories(t *testing.T) {
	t.Run("matching source and destination", func(t *testing.T) {
		source, _, _ := newMigrationFixture(t)
		manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 7, 8, 9, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(t.TempDir(), "authority-destination")
		if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
			t.Fatal(err)
		}
		got, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft)
		if err != nil {
			t.Fatal(err)
		}
		if !sameMigrationIdentity(got, manifest) {
			t.Fatalf("validated manifest=%+v want=%+v", got, manifest)
		}
	})
	t.Run("source cut changed", func(t *testing.T) {
		source, paired, _ := newMigrationFixture(t)
		if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(t.TempDir(), "authority-destination")
		if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
			t.Fatal(err)
		}
		convertFixtureDatabase(t, paired, "", nil, func(status *Status) { status.Last++ })
		if _, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("changed source accepted: %v", err)
		}
	})
	t.Run("destination cut changed", func(t *testing.T) {
		source, _, _ := newMigrationFixture(t)
		if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		destination := filepath.Join(t.TempDir(), "authority-destination")
		if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
			t.Fatal(err)
		}
		destinationCfg := engineTestConfig(destination, hashicorpConsensusEngine)
		convertFixtureDatabase(t, destinationCfg, string(EngineHashiCorpRaft), nil, func(status *Status) { status.Last++ })
		if _, err := ValidatePreparedAuthorityMigration(source, destination, EngineHashiCorpRaft); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("changed destination accepted: %v", err)
		}
	})
}

func TestExecuteAuthorityMigrationDoesNotCopySiblingNativeDomains(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	nativeRoot := filepath.Join(filepath.Dir(source), "native-domains")
	if err := os.Mkdir(nativeRoot, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"namespace.db", "placement.db", "writerlease.db"} {
		if err := os.WriteFile(filepath.Join(nativeRoot, name), []byte("operator-owned-native-state"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 24, 4, 5, 6, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "authority-destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(destination, "native-domains")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("executor copied sibling native directory: %v", err)
	}
	for _, name := range []string{"namespace.db", "placement.db", "writerlease.db"} {
		got, err := os.ReadFile(filepath.Join(nativeRoot, name))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "operator-owned-native-state" {
			t.Fatalf("executor changed sibling native file %s", name)
		}
	}
	if manifest.MigrationID == "" {
		t.Fatal("migration manifest has no identity")
	}
}

func TestExecuteAuthorityMigrationRejectsMissingManifestAndExistingDestination(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	destination := filepath.Join(t.TempDir(), "authority-destination")
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("missing manifest err=%v", err)
	}
	if err := os.Mkdir(destination, 0700); err != nil {
		t.Fatal(err)
	}
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err == nil || !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unplayable existing destination err=%v manifest=%v", err, manifest)
	}
}

func TestRollbackAuthorityMigrationRetainsDestinationAndSource(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 24, 5, 6, 7, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "authority-destination")
	if _, err = ExecuteAuthorityMigration(source, destination, EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	if err = ensureConsensusEngineOwnership(destination, hashicorpConsensusEngine, nil); err != nil {
		t.Fatal(err)
	}
	quarantine := filepath.Join(t.TempDir(), "authority-rollback")
	got, err := RollbackAuthorityMigration(destination, quarantine)
	if err != nil {
		t.Fatal(err)
	}
	if !sameMigrationIdentity(got, manifest) {
		t.Fatalf("rollback manifest=%+v want=%+v", got, manifest)
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination remains after rollback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, authorityDatabaseFileName)); err != nil {
		t.Fatalf("quarantine lost destination database: %v", err)
	}
	if _, err := os.Stat(filepath.Join(source, authorityDatabaseFileName)); err != nil {
		t.Fatalf("rollback lost source database: %v", err)
	}
}

func TestAuthorityMigrationRejectsUnstableSourceCut(t *testing.T) {
	t.Run("plan rejects pending tail", func(t *testing.T) {
		source, paired, _ := newMigrationFixture(t)
		convertFixtureDatabase(t, paired, "", nil, func(status *Status) {
			status.Last = 3
			status.Committed = 2
			status.Applied = 2
			status.Pending = true
		})
		if _, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("unstable plan err=%v", err)
		}
	})

	t.Run("execute rechecks source after planning", func(t *testing.T) {
		source, paired, _ := newMigrationFixture(t)
		manifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}
		convertFixtureDatabase(t, paired, "", nil, func(status *Status) {
			status.Last = 1
			status.Committed = 0
			status.Applied = 0
			status.Pending = true
		})
		if _, err := ExecuteAuthorityMigration(source, filepath.Join(t.TempDir(), "destination"), EngineHashiCorpRaft); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("unstable execute err=%v manifest=%+v", err, manifest)
		}
	})
}
