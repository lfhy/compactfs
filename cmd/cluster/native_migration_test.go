package clusterruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterauthority "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

func testNativeCut() NativeMigrationCut {
	return NativeMigrationCut{ClusterID: "cluster", NodeID: "meta-1", Incarnation: "incarnation", Epoch: 3, Last: 7, Committed: 7, Applied: 7, HeadHash: strings.Repeat("a", 64), AuthorityDigest: strings.Repeat("b", 64)}
}

func testAuthorityMigrationManifest() clusterauthority.AuthorityMigrationManifest {
	return clusterauthority.AuthorityMigrationManifest{
		Destination:  clusterauthority.MigrationEngine{Engine: clusterauthority.EngineHashiCorpRaft, Version: clusterauthority.EngineVersionV1},
		SourceDigest: strings.Repeat("b", 64),
		Source: clusterauthority.MigrationCut{Engine: clusterauthority.EngineWeightedRaft, EngineVersion: clusterauthority.EngineVersionV1,
			ClusterID: "cluster", NodeID: "meta-1", Incarnation: "incarnation", Epoch: 3,
			Last: 7, Committed: 7, Applied: 7, HeadHash: strings.Repeat("a", 64)},
	}
}

func TestValidateNativeMigrationCutAgainstAuthorityManifest(t *testing.T) {
	manifest := testAuthorityMigrationManifest()
	cut := testNativeCut()
	if err := ValidateNativeMigrationCutAgainstAuthorityManifest(cut, manifest, manifest.Destination); err != nil {
		t.Fatalf("matching cut rejected: %v", err)
	}
	cases := []struct {
		name string
		cut  NativeMigrationCut
		want clusterauthority.MigrationEngine
	}{
		{name: "digest", cut: func() NativeMigrationCut { value := cut; value.AuthorityDigest = strings.Repeat("c", 64); return value }(), want: manifest.Destination},
		{name: "head", cut: func() NativeMigrationCut { value := cut; value.HeadHash = strings.Repeat("c", 64); return value }(), want: manifest.Destination},
		{name: "destination", cut: cut, want: clusterauthority.MigrationEngine{Engine: clusterauthority.EngineWeightedRaft, Version: clusterauthority.EngineVersionV1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateNativeMigrationCutAgainstAuthorityManifest(tc.cut, manifest, tc.want); !errors.Is(err, ErrNativeMigration) {
				t.Fatalf("mismatch accepted: %v", err)
			}
		})
	}
}

func TestPlanNativeMigrationFromAuthorityUsesCanonicalManifest(t *testing.T) {
	root := t.TempDir()
	authorityDirectory := filepath.Join(root, "authority")
	if err := os.Mkdir(authorityDirectory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := testAuthorityMigrationManifest()
	sourceJSON, err := json.Marshal(manifest.Source)
	if err != nil {
		t.Fatal(err)
	}
	sourceDigest := sha256.Sum256(sourceJSON)
	manifest.SourceDigest = hex.EncodeToString(sourceDigest[:])
	manifest.Format = "compactfs-authority-migration"
	manifest.FormatVersion = 1
	manifest.Sequence = 1
	manifest.CreatedAt = "2026-11-25T06:07:08Z"
	identity := string(manifest.Source.Engine) + "/" + fmt.Sprint(manifest.Source.EngineVersion) + "\x00" +
		manifest.Source.ClusterID + "\x00" + manifest.Source.NodeID + "\x00" + manifest.Source.Incarnation + "\x00" +
		fmt.Sprint(manifest.Source.Epoch) + "\x00" + fmt.Sprint(manifest.Source.Last) + "\x00" +
		fmt.Sprint(manifest.Source.Committed) + "\x00" + fmt.Sprint(manifest.Source.Applied) + "\x00" +
		manifest.Source.HeadHash + "\x00" + string(manifest.Destination.Engine) + "/" + fmt.Sprint(manifest.Destination.Version)
	identitySum := sha256.Sum256([]byte(identity))
	manifest.MigrationID = hex.EncodeToString(identitySum[:])[:32]
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(authorityDirectory, "authority-migration.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	nativeSource := filepath.Join(root, "namespace.db")
	if err := os.WriteFile(nativeSource, []byte("namespace"), 0600); err != nil {
		t.Fatal(err)
	}
	nativeManifest, err := PlanNativeMigrationFromAuthority(filepath.Join(root, "native-migration.json"), authorityDirectory, manifest.Destination,
		[]NativeMigrationDomainSpec{{Name: "namespace", SourcePath: nativeSource, Target: "namespace.db", Applied: 7}}, time.Date(2026, 11, 25, 6, 7, 8, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if nativeManifest.Source.AuthorityDigest != manifest.SourceDigest || nativeManifest.Source.Last != manifest.Source.Last {
		t.Fatalf("native source=%+v authority source=%+v", nativeManifest.Source, manifest.Source)
	}
}

func TestValidateMigrationBundleBindsPreparedTargets(t *testing.T) {
	root := t.TempDir()
	authoritySource := filepath.Join(root, "authority-source")
	a, err := clusterauthority.Open(clusterauthority.Config{
		Directory: authoritySource, ClusterID: "bundle-cluster", NodeID: "meta-a", PeerNodeID: "meta-b",
		Incarnation: "bundle-incarnation", Epoch: 1, Role: clusterauthority.Follower,
		Engine: clusterauthority.EnginePairedAuthority, EngineVersion: clusterauthority.EngineVersionV1,
		Weighted: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := clusterauthority.PlanAuthorityMigrationTo(authoritySource, clusterauthority.EngineHashiCorpRaft, time.Date(2026, 11, 25, 8, 9, 10, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	authorityDestination := filepath.Join(root, "authority-destination")
	if _, err := clusterauthority.ExecuteAuthorityMigration(authoritySource, authorityDestination, clusterauthority.EngineHashiCorpRaft); err != nil {
		t.Fatal(err)
	}
	nativeSource := filepath.Join(root, "namespace.db")
	if err := os.WriteFile(nativeSource, []byte("namespace-v1"), 0600); err != nil {
		t.Fatal(err)
	}
	nativeManifestPath := filepath.Join(root, "native-migration.json")
	if _, err := PlanNativeMigrationFromAuthority(nativeManifestPath, authoritySource, authorityManifest.Destination,
		[]NativeMigrationDomainSpec{{Name: "namespace", SourcePath: nativeSource, Target: "namespace.db", Applied: 0}},
		time.Date(2026, 11, 25, 8, 9, 11, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	nativeDestination := filepath.Join(root, "native-destination")
	if _, err := ExecuteNativeMigration(nativeManifestPath, nativeDestination); err != nil {
		t.Fatal(err)
	}
	targetManifestPath, targetInventoryPath, targetStateDirs := writeRolloutTargetState(t, root, authorityManifest)
	bundle, err := ValidateMigrationBundleWithHashiCorpTarget(authoritySource, authorityDestination, nativeManifestPath, nativeDestination, authorityManifest.Destination,
		HashiCorpTargetPreflight{ManifestPath: targetManifestPath, InventoryPath: targetInventoryPath, StateDirectories: targetStateDirs})
	if err != nil {
		t.Fatal(err)
	}
	if bundle.Authority.MigrationID != authorityManifest.MigrationID || bundle.Native.Phase != nativeMigrationPhaseDone || bundle.HashiCorp == nil {
		t.Fatalf("unexpected validated bundle: %+v", bundle)
	}
	if _, err := ValidateMigrationBundle(authoritySource, authorityDestination, nativeManifestPath, nativeDestination, authorityManifest.Destination); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("HashiCorp preflight bypass accepted: %v", err)
	}
	if err := os.WriteFile(nativeSource, []byte("namespace-v2"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateMigrationBundleWithHashiCorpTarget(authoritySource, authorityDestination, nativeManifestPath, nativeDestination, authorityManifest.Destination,
		HashiCorpTargetPreflight{ManifestPath: targetManifestPath, InventoryPath: targetInventoryPath, StateDirectories: targetStateDirs}); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("changed native source accepted: %v", err)
	}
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
	nestedDestination := filepath.Join(namespace, "nested", "destination")
	if _, err := ExecuteNativeMigration(manifestPath, nestedDestination); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("destination nested under source was accepted: %v", err)
	}
	if got, err := os.ReadFile(namespace); err != nil || string(got) != "namespace-state" {
		t.Fatalf("nested destination changed source file: got=%q err=%v", got, err)
	}
	outside := filepath.Join(root, "outside")
	if err := os.Mkdir(outside, 0700); err != nil {
		t.Fatal(err)
	}
	redirect := filepath.Join(root, "redirect")
	if err := os.Symlink(outside, redirect); err != nil {
		t.Fatal(err)
	}
	redirectedDestination := filepath.Join(redirect, "destination")
	if _, err := ExecuteNativeMigration(manifestPath, redirectedDestination); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("destination through parent symlink was accepted: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(outside, "destination")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("redirected destination was created outside root: %v", err)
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
	if _, err := RollbackNativeMigration(filepath.Join(destination, "nested"), destination); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("reverse-overlapping rollback paths were accepted: %v", err)
	}
	quarantineOutside := filepath.Join(root, "quarantine-outside")
	if err := os.Mkdir(quarantineOutside, 0700); err != nil {
		t.Fatal(err)
	}
	quarantineRedirect := filepath.Join(root, "quarantine-redirect")
	if err := os.Symlink(quarantineOutside, quarantineRedirect); err != nil {
		t.Fatal(err)
	}
	redirectedQuarantine := filepath.Join(quarantineRedirect, "quarantine")
	if _, err := RollbackNativeMigration(destination, redirectedQuarantine); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("quarantine through parent symlink was accepted: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(quarantineOutside, "quarantine")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("redirected quarantine was created outside root: %v", err)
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
	outside := filepath.Join(root, "source-outside")
	if err := os.Mkdir(outside, 0700); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(outside, "state.db")
	if err := os.WriteFile(outsideFile, []byte("outside-state"), 0600); err != nil {
		t.Fatal(err)
	}
	parentLink := filepath.Join(root, "source-parent-link")
	if err := os.Symlink(outside, parentLink); err != nil {
		t.Fatal(err)
	}
	_, err := PlanNativeMigration(filepath.Join(root, "symlink-parent-manifest.json"), testNativeCut(), []NativeMigrationDomainSpec{{Name: "state", SourcePath: filepath.Join(parentLink, "state.db"), Target: "state.db"}}, time.Now())
	if !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("source parent symlink was accepted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "symlink-parent-manifest.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("manifest was published after source parent symlink: %v", err)
	}
	manifestOutside := filepath.Join(root, "manifest-outside")
	if err := os.Mkdir(manifestOutside, 0700); err != nil {
		t.Fatal(err)
	}
	manifestRedirect := filepath.Join(root, "manifest-redirect")
	if err := os.Symlink(manifestOutside, manifestRedirect); err != nil {
		t.Fatal(err)
	}
	_, err = PlanNativeMigration(filepath.Join(manifestRedirect, nativeMigrationFile), testNativeCut(), []NativeMigrationDomainSpec{{Name: "state", SourcePath: file, Target: "state.db"}}, time.Now())
	if !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("manifest parent symlink was accepted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(manifestOutside, nativeMigrationFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("manifest was published through parent symlink: %v", err)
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
	manifest, err := PlanNativeMigration(manifestPath, testNativeCut(), []NativeMigrationDomainSpec{{Name: "state", SourcePath: file, Target: "state.db"}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := copyNativeFile(file, filepath.Join(root, "direct-copy", "state.db"), manifest.Domains[0]); !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("copy accepted changed source metadata: %v", err)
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
