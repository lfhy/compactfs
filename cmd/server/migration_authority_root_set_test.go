package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationAuthorityRootSetCLIParsesStrictActions(t *testing.T) {
	root := t.TempDir()
	args := []string{"migration-authority-root-set", "prepare", "--config=", "--source", filepath.Join(root, "source"), "--target-manifest", filepath.Join(root, "target.json"), "--destination-dirs", filepath.Join(root, "destinations.json"), "--quarantine", filepath.Join(root, "staging-quarantine")}
	var prepare Command
	if err := prepare.Init(args...); err != nil {
		t.Fatal(err)
	}
	if prepare.migrationAuthorityRootSet == nil || prepare.migrationAuthorityRootSet.action != "prepare" {
		t.Fatalf("unexpected prepare command: %+v", prepare.migrationAuthorityRootSet)
	}
	var rollback Command
	if err := rollback.Init("migration-authority-root-set", "rollback", "--config=", "--source", filepath.Join(root, "source"), "--target-manifest", filepath.Join(root, "target.json"), "--destination-dirs", filepath.Join(root, "destinations.json"), "--quarantine-dirs", filepath.Join(root, "quarantines.json")); err != nil {
		t.Fatal(err)
	}
	if rollback.migrationAuthorityRootSet == nil || rollback.migrationAuthorityRootSet.action != "rollback" {
		t.Fatalf("unexpected rollback command: %+v", rollback.migrationAuthorityRootSet)
	}
	if err := rollback.Init("migration-authority-root-set", "rollback", "--config=", "--source", filepath.Join(root, "source"), "--target-manifest", filepath.Join(root, "target.json"), "--destination-dirs", filepath.Join(root, "destinations.json"), "--quarantine", filepath.Join(root, "staging-quarantine")); err == nil {
		t.Fatal("rollback accepted prepare-only quarantine")
	}
}

func TestMigrationAuthorityRootSetCLIPrepareRollback(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	targetPath := filepath.Join(root, "target.json")
	destinationMapPath := filepath.Join(root, "destinations.json")
	quarantineRoot := filepath.Join(root, "staging-quarantine")
	quarantineMapPath := filepath.Join(root, "quarantines.json")
	a, err := authority.Open(authority.Config{
		Directory: source, ClusterID: "root-set-cli-cluster", NodeID: "source", PeerNodeID: "peer-source",
		Incarnation: "root-set-cli-incarnation", Epoch: 4, Role: authority.Follower,
		Engine: authority.EngineWeightedRaft, EngineVersion: authority.EngineVersionV1, Weighted: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := authority.PlanAuthorityMigrationTo(source, authority.EngineHashiCorpRaft, time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := authority.NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "root-set-cli-group", 1, manifest.Source.Epoch, []authority.HashiCorpTargetMember{
		{NodeID: "member-a", Address: "127.0.0.1:25001", PeerNodeID: "raft:member-a", Incarnation: "cli-a", Epoch: manifest.Source.Epoch, CertificateFingerprint: strings.Repeat("a", 64)},
		{NodeID: "member-b", Address: "127.0.0.1:25002", PeerNodeID: "raft:member-b", Incarnation: "cli-b", Epoch: manifest.Source.Epoch, CertificateFingerprint: strings.Repeat("b", 64)},
	}, time.Date(2026, 12, 3, 10, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.PublishHashiCorpTargetManifest(targetPath, target); err != nil {
		t.Fatal(err)
	}
	destinations := map[string]string{
		"member-a": filepath.Join(root, "fresh", "member-a"),
		"member-b": filepath.Join(root, "fresh", "member-b"),
	}
	quarantines := map[string]string{
		"member-a": filepath.Join(root, "rollback", "member-a"),
		"member-b": filepath.Join(root, "rollback", "member-b"),
	}
	writeCanonicalRootSetMap(t, destinationMapPath, destinations)
	writeCanonicalRootSetMap(t, quarantineMapPath, quarantines)
	prepare := &migrationAuthorityRootSetCommand{action: "prepare", source: source, targetManifest: targetPath, destinationDirectories: destinationMapPath, quarantine: quarantineRoot}
	var prepared bytes.Buffer
	if err := prepare.run(&prepared); err != nil {
		t.Fatal(err)
	}
	var prepareResult migrationAuthorityRootSetResult
	if err := json.Unmarshal(prepared.Bytes(), &prepareResult); err != nil {
		t.Fatal(err)
	}
	if prepareResult.Mode != "hashicorp-authority-root-set" || prepareResult.WALConverted || prepareResult.TargetID != target.MigrationID || prepareResult.MigrationID != manifest.MigrationID {
		t.Fatalf("unexpected prepare result: %+v", prepareResult)
	}
	for nodeID, directory := range destinations {
		if _, err := os.Stat(filepath.Join(directory, "authority.db")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("fresh root %s contains authority.db: %v", nodeID, err)
		}
	}
	rollback := &migrationAuthorityRootSetCommand{action: "rollback", source: source, targetManifest: targetPath, destinationDirectories: destinationMapPath, quarantineDirectories: quarantineMapPath}
	var rolledBack bytes.Buffer
	if err := rollback.run(&rolledBack); err != nil {
		t.Fatal(err)
	}
	var rollbackResult migrationAuthorityRootSetResult
	if err := json.Unmarshal(rolledBack.Bytes(), &rollbackResult); err != nil {
		t.Fatal(err)
	}
	if !rollbackResult.Quarantined || rollbackResult.WALConverted || rollbackResult.TargetID != target.MigrationID {
		t.Fatalf("unexpected rollback result: %+v", rollbackResult)
	}
	for nodeID, directory := range destinations {
		if _, err := os.Stat(directory); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination %s remains after rollback: %v", nodeID, err)
		}
		if _, err := os.Stat(quarantines[nodeID]); err != nil {
			t.Fatalf("quarantine %s missing: %v", nodeID, err)
		}
	}
}

func writeCanonicalRootSetMap(t *testing.T, path string, directories map[string]string) {
	t.Helper()
	raw, err := json.Marshal(directories)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
}
