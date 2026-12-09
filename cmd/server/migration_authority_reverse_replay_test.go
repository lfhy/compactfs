package server

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func prepareReplayFixture(t *testing.T) (root, source, destination string) {
	t.Helper()
	root = t.TempDir()
	source = filepath.Join(root, "hashicorp", "authority.db")
	if err := os.MkdirAll(filepath.Dir(source), 0700); err != nil {
		t.Fatal(err)
	}
	writeReverseCLISource(t, source)
	destination = filepath.Join(root, "weighted-genesis")
	prepare := &migrationAuthorityReverseCommand{
		action: "prepare", source: source, destination: destination,
		clusterID: "reverse-cli-cluster", nodeID: "reverse-a", peerNodeID: "raft:reverse-a",
		incarnation: "reverse-generation", epoch: 9, raftClusterID: "reverse-raft",
		members: "reverse-a:1:100,reverse-b:1:20,reverse-c:1:30",
	}
	if err := prepare.run(&bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	return root, source, destination
}

func TestMigrationAuthorityReverseCLIParsesReplayNative(t *testing.T) {
	root := t.TempDir()
	var command Command
	args := []string{
		"migration-authority-reverse", "replay-native", "--config=",
		"--destination", filepath.Join(root, "prepared"),
		"--authority", filepath.Join(root, "serving-authority"),
		"--metadata", filepath.Join(root, "namespace.db"),
		"--metadata-engine", "bbolt",
		"--data-volume-bytes", "33554432",
	}
	if err := command.Init(args...); err != nil {
		t.Fatal(err)
	}
	if command.migrationAuthorityReverse == nil || command.migrationAuthorityReverse.action != "replay-native" {
		t.Fatalf("unexpected command: %+v", command.migrationAuthorityReverse)
	}
	invalid := [][]string{
		{"migration-authority-reverse", "replay-native", "--config=", "--destination", filepath.Join(root, "prepared")},
		{"migration-authority-reverse", "replay-native", "--config=", "--destination", filepath.Join(root, "prepared"), "--authority", filepath.Join(root, "prepared"), "--metadata", filepath.Join(root, "namespace.db")},
		{"migration-authority-reverse", "replay-native", "--config=", "--destination", filepath.Join(root, "prepared"), "--authority", filepath.Join(root, "serving"), "--metadata", filepath.Join(root, "namespace.db"), "--epoch", "9"},
		{"migration-authority-reverse", "replay-native", "--config=", "--destination", filepath.Join(root, "prepared"), "--authority", filepath.Join(root, "serving"), "--metadata", filepath.Join(root, "namespace.db"), "--data-volume-bytes", "-1"},
	}
	for _, args := range invalid {
		if err := command.Init(args...); err == nil {
			t.Fatalf("replay-native accepted invalid arguments: %v", args)
		}
	}
	if err := command.Init("migration-authority-reverse", "prepare", "--config=", "--source", filepath.Join(root, "authority.db"), "--destination", filepath.Join(root, "destination"), "--node-id", "reverse-a", "--peer-node-id", "raft:reverse-a", "--incarnation", "generation", "--epoch", "9", "--raft-cluster-id", "raft", "--members", "reverse-a:1:100", "--metadata", filepath.Join(root, "namespace.db")); err == nil {
		t.Fatal("prepare accepted replay-native metadata")
	}
}

func TestMigrationAuthorityReverseReplayNativeRefusesExistingNatives(t *testing.T) {
	root, _, destination := prepareReplayFixture(t)
	if err := os.WriteFile(filepath.Join(root, "namespace.db"), []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := replayReverseNativeDomains(t.Context(), reverseNativeReplayOptions{
		AuthoritySource:    destination,
		AuthorityDirectory: filepath.Join(root, "serving-authority"),
		MetadataPath:       filepath.Join(root, "namespace.db"),
		IndexPath:          filepath.Join(root, "namespace.db.cluster-objects.db"),
		Expected:           map[string]uint64{"namespace": 3},
	})
	if err == nil || !strings.Contains(err.Error(), "must be absent") {
		t.Fatalf("existing native path accepted: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "serving-authority")); !os.IsNotExist(err) {
		t.Fatalf("replay copied an authority before native path refusal: %v", err)
	}
	if _, err := authority.ValidatePreparedHashiCorpReverseGenesis(destination); err != nil {
		t.Fatalf("source evidence changed: %v", err)
	}
}

func TestMigrationAuthorityReverseReplayNativePreservesSourceOnReplayFailure(t *testing.T) {
	root, _, destination := prepareReplayFixture(t)
	_, err := replayReverseNativeDomains(t.Context(), reverseNativeReplayOptions{
		AuthoritySource:    destination,
		AuthorityDirectory: filepath.Join(root, "serving-authority"),
		MetadataPath:       filepath.Join(root, "namespace.db"),
		IndexPath:          filepath.Join(root, "namespace.db.cluster-objects.db"),
		Expected:           map[string]uint64{"namespace": 3, "placement": 3, "writer-lease": 3},
	})
	if err == nil {
		t.Fatal("synthetic non-native payload replayed successfully")
	}
	if !strings.Contains(err.Error(), "replay native domain") {
		t.Fatalf("unexpected replay error: %v", err)
	}
	if _, err := authority.ValidatePreparedHashiCorpReverseGenesis(destination); err != nil {
		t.Fatalf("source evidence changed after replay failure: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "serving-authority", "authority.db")); err != nil {
		t.Fatalf("serving authority copy missing after failure: %v", err)
	}
}

func TestCopyReverseAuthorityTreeRejectsSymlinks(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.MkdirAll(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "authority.db"), []byte("db"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(source, "authority.db"), filepath.Join(source, "linked.db")); err != nil {
		t.Fatal(err)
	}
	err := copyReverseAuthorityTree(source, filepath.Join(root, "destination"))
	if err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("authority copy accepted a symlink: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "destination")); !os.IsNotExist(err) {
		t.Fatalf("failed copy left a destination: %v", err)
	}
}

// TestMigrationAuthorityReverseReplayNativeRetainedArtifact is opt-in because it
// needs a real HashiCorp reverse genesis prepared from a retained target. It
// proves the offline replay reaches the manifest cut and that the source stays
// untouched; it does not start serving or read Data objects.
func TestMigrationAuthorityReverseReplayNativeRetainedArtifact(t *testing.T) {
	source := strings.TrimSpace(os.Getenv("COMPACTFS_REVERSE_REPLAY_SOURCE"))
	if source == "" {
		t.Skip("COMPACTFS_REVERSE_REPLAY_SOURCE not set")
	}
	manifest, err := authority.ValidatePreparedHashiCorpReverseGenesis(source)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	result, err := replayReverseNativeDomains(t.Context(), reverseNativeReplayOptions{
		AuthoritySource:    source,
		AuthorityDirectory: filepath.Join(root, "serving-authority"),
		MetadataPath:       filepath.Join(root, "namespace.db"),
		IndexPath:          filepath.Join(root, "namespace.db.cluster-objects.db"),
		Expected:           manifest.Cut.DomainApplied,
	})
	if err != nil {
		t.Fatal(err)
	}
	for domain, expected := range manifest.Cut.DomainApplied {
		if result.Native[domain] != expected {
			t.Fatalf("domain %s ended at %d, expected %d", domain, result.Native[domain], expected)
		}
	}
	if result.PersistedNamespace != manifest.Cut.DomainApplied["namespace"] ||
		result.PersistedPlacement != manifest.Cut.DomainApplied["placement"] {
		t.Fatalf("persisted cuts %d/%d differ from manifest", result.PersistedNamespace, result.PersistedPlacement)
	}
	if result.ServingStarted || result.DataReadbackChecked {
		t.Fatalf("offline replay claimed serving or readback: %+v", result)
	}
	if _, err := authority.ValidatePreparedHashiCorpReverseGenesis(source); err != nil {
		t.Fatalf("source evidence changed during replay: %v", err)
	}
	out, _ := json.Marshal(result)
	t.Logf("reverse native replay %s", out)
}
