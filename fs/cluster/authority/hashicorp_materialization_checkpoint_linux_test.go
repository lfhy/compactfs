package authority

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestHashiCorpMaterializationCheckpointBindsPreStartPackage(t *testing.T) {
	f := newPreStartPackageFixture(t)
	spec := HashiCorpMaterializationSpec{
		PreStart:       f.spec,
		CheckpointPath: filepath.Join(f.root, "materialization-checkpoint.json"),
		Now:            time.Date(2026, 12, 6, 1, 2, 3, 0, time.UTC),
	}
	marker, err := PrepareHashiCorpMaterialization(spec)
	if err != nil {
		t.Fatal(err)
	}
	if marker.Phase != hashicorpMaterializationCheckpointPhase || marker.PlanSHA256 == "" || marker.PreStartCheckpointSHA256 == "" {
		t.Fatalf("unexpected materialization checkpoint: %+v", marker)
	}
	retrySpec := spec
	retrySpec.Now = spec.Now.Add(time.Hour)
	retry, err := PrepareHashiCorpMaterialization(retrySpec)
	if err != nil || !reflect.DeepEqual(retry, marker) {
		t.Fatalf("idempotent materialization retry changed marker: retry=%+v err=%v", retry, err)
	}
	inspected, err := InspectHashiCorpMaterialization(spec)
	if err != nil || !reflect.DeepEqual(inspected, marker) {
		t.Fatalf("materialization inspect=%+v err=%v want=%+v", inspected, err, marker)
	}
	fork := marker
	fork.TargetDigest = strings.Repeat("e", 64)
	if err := PublishHashiCorpMaterializationCheckpoint(spec.CheckpointPath, fork); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("changed materialization checkpoint was accepted: %v", err)
	}
	alias := spec
	alias.CheckpointPath = spec.PreStart.PlanPath
	if _, err := PrepareHashiCorpMaterialization(alias); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("checkpoint alias was accepted: %v", err)
	}
	alias.CheckpointPath = spec.PreStart.AuthorityQuarantines[f.ids[0]]
	if _, err := PrepareHashiCorpMaterialization(alias); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("checkpoint under Authority quarantine was accepted: %v", err)
	}
	alias.CheckpointPath = spec.PreStart.SeedQuarantineRoot
	if _, err := PrepareHashiCorpMaterialization(alias); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("checkpoint under seed quarantine was accepted: %v", err)
	}

	sidecarPath := HashiCorpFirstStartRestorePath(f.spec.AuthorityDirectories[f.ids[0]])
	original, err := os.ReadFile(sidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sidecarPath, append(original, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectHashiCorpMaterialization(spec); err == nil {
		t.Fatal("materialization inspection accepted non-canonical sidecar")
	}
	if err := os.WriteFile(sidecarPath, original, 0o600); err != nil {
		t.Fatal(err)
	}
}
