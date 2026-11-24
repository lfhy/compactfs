package clusterruntime

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils"
)

func testNativeCut() NativeMigrationCut {
	return NativeMigrationCut{ClusterID: "cluster", NodeID: "meta-1", Incarnation: "incarnation", Epoch: 3, Last: 7, Committed: 7, Applied: 7, HeadHash: strings.Repeat("a", 64), AuthorityDigest: strings.Repeat("b", 64)}
}

func TestNativeMigrationPlanExecuteVerifyAndRollback(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	namespace := filepath.Join(source, "namespace.db")
	placement := filepath.Join(source, "placement.db")
	if err := os.WriteFile(namespace, []byte("namespace-state"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(placement, []byte("placement-state"), 0640); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(source, nativeMigrationFile)
	manifest, err := PlanNativeMigration(manifestPath, testNativeCut(), []NativeMigrationDomainSpec{
		{Name: "namespace", SourcePath: namespace, Target: "namespace.db", Applied: 7},
		{Name: "placement", SourcePath: placement, Target: "placement.db", Applied: 6},
	}, time.Date(2026, 11, 25, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.MigrationID == "" || manifest.Phase != nativeMigrationPhasePlan {
		t.Fatalf("unexpected plan: %+v", manifest)
	}
	if got, err := PlanNativeMigration(manifestPath, testNativeCut(), []NativeMigrationDomainSpec{{Name: "namespace", SourcePath: namespace, Target: "namespace.db", Applied: 7}, {Name: "placement", SourcePath: placement, Target: "placement.db", Applied: 6}}, time.Now()); err != nil || got.MigrationID != manifest.MigrationID {
		t.Fatalf("idempotent plan got=%+v err=%v", got, err)
	}
	destination := filepath.Join(root, "destination")
	installed, err := ExecuteNativeMigration(manifestPath, destination)
	if err != nil {
		t.Fatal(err)
	}
	if installed.MigrationID != manifest.MigrationID || installed.Phase != nativeMigrationPhaseDone {
		t.Fatalf("unexpected install: %+v", installed)
	}
	for _, name := range []string{"namespace.db", "placement.db"} {
		if _, err := os.Stat(filepath.Join(destination, name)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ExecuteNativeMigration(manifestPath, destination); err != nil {
		t.Fatalf("idempotent execute: %v", err)
	}
	if err := os.WriteFile(filepath.Join(destination, "unexpected.db"), []byte("unexpected"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteNativeMigration(manifestPath, destination); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("destination extra file was accepted: %v", err)
	}
	if err := os.Remove(filepath.Join(destination, "unexpected.db")); err != nil {
		t.Fatal(err)
	}
	quarantine := filepath.Join(root, "quarantine")
	rolled, err := RollbackNativeMigration(destination, quarantine)
	if err != nil {
		t.Fatal(err)
	}
	if rolled.MigrationID != manifest.MigrationID || rolled.Phase != nativeMigrationPhaseRoll {
		t.Fatalf("unexpected rollback: %+v", rolled)
	}
	if quarantined, err := readNativeMigrationManifest(filepath.Join(quarantine, nativeMigrationFile)); err != nil || quarantined.Phase != nativeMigrationPhaseRoll {
		t.Fatalf("rollback phase was not persisted: %+v err=%v", quarantined, err)
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination remains after rollback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(quarantine, "namespace.db")); err != nil {
		t.Fatal(err)
	}
	rolledManifest, err := readNativeMigrationManifest(filepath.Join(quarantine, nativeMigrationFile))
	if err != nil {
		t.Fatal(err)
	}
	if rolledManifest.Phase != nativeMigrationPhaseRoll {
		t.Fatalf("quarantine manifest phase=%q want %q", rolledManifest.Phase, nativeMigrationPhaseRoll)
	}
	if _, err := os.Stat(namespace); err != nil {
		t.Fatalf("source removed by migration: %v", err)
	}
}

func TestNativeMigrationRejectsLiveSourceSymlinkAndTraversal(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(source, "state.db")
	if err := os.WriteFile(file, []byte("state"), 0600); err != nil {
		t.Fatal(err)
	}
	locked, err := utils.LockState(file)
	if err != nil {
		t.Fatal(err)
	}
	_, err = PlanNativeMigration(filepath.Join(source, nativeMigrationFile), testNativeCut(), []NativeMigrationDomainSpec{{Name: "state", SourcePath: file, Target: "state.db"}}, time.Now())
	locked()
	if !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("live source was accepted: %v", err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "outside"), file); err != nil {
		t.Fatal(err)
	}
	_, err = PlanNativeMigration(filepath.Join(source, nativeMigrationFile), testNativeCut(), []NativeMigrationDomainSpec{{Name: "state", SourcePath: file, Target: "state.db"}}, time.Now())
	if !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("source symlink was accepted: %v", err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("state"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = PlanNativeMigration(filepath.Join(source, nativeMigrationFile), testNativeCut(), []NativeMigrationDomainSpec{{Name: "state", SourcePath: file, Target: "../escape.db"}}, time.Now())
	if !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("traversal target was accepted: %v", err)
	}
}

func TestNativeMigrationRejectsTamperedSourceAndManifest(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(source, "state.db")
	if err := os.WriteFile(file, []byte("state"), 0600); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(source, nativeMigrationFile)
	if _, err := PlanNativeMigration(manifestPath, testNativeCut(), []NativeMigrationDomainSpec{{Name: "state", SourcePath: file, Target: "state.db"}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteNativeMigration(manifestPath, filepath.Join(root, "destination")); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("tampered source was accepted: %v", err)
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, append(raw, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteNativeMigration(manifestPath, filepath.Join(root, "destination-2")); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("noncanonical manifest was accepted: %v", err)
	}
	duplicate := strings.Replace(string(raw), `{"format":`, `{"format":"duplicate","format":`, 1)
	if err := os.WriteFile(manifestPath, []byte(duplicate), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteNativeMigration(manifestPath, filepath.Join(root, "destination-3")); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("duplicate manifest field was accepted: %v", err)
	}
}

func TestNativeMigrationRejectsUnstableAuthorityCut(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(source, "state.db")
	if err := os.WriteFile(file, []byte("state"), 0600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		cut  NativeMigrationCut
	}{
		{name: "pending", cut: func() NativeMigrationCut { cut := testNativeCut(); cut.Applied--; return cut }()},
		{name: "uncommitted", cut: func() NativeMigrationCut { cut := testNativeCut(); cut.Last++; return cut }()},
	}
	for _, tc := range cases {
		_, err := PlanNativeMigration(filepath.Join(source, "native-"+tc.name+".json"), tc.cut,
			[]NativeMigrationDomainSpec{{Name: "state", SourcePath: file, Target: "state.db"}}, time.Now())
		if !errors.Is(err, ErrNativeMigration) {
			t.Fatalf("unstable %s cut was accepted: %v", tc.name, err)
		}
	}
}
