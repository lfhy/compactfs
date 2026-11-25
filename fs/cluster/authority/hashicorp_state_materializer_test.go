package authority

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMaterializeHashiCorpTargetStateCopiesAndQuarantinesEachMember(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 16, 20, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "materialize-group", 12, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 16, 20, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	sources, destinations := map[string]string{}, map[string]string{}
	for _, member := range target.Members {
		sources[member.NodeID] = filepath.Join(root, "source", member.NodeID)
		destinations[member.NodeID] = filepath.Join(root, "destination", member.NodeID)
		writeInventoryStateMember(t, sources[member.NodeID], target, member)
	}
	inventory, err := MaterializeHashiCorpTargetState(target, sources, destinations)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpTargetState(target, inventory, destinations); err != nil {
		t.Fatal(err)
	}
	if _, err := MaterializeHashiCorpTargetState(target, sources, destinations); err != nil {
		t.Fatalf("idempotent materialization: %v", err)
	}
	quarantine := filepath.Join(root, "quarantine")
	if err := QuarantineHashiCorpTargetState(target, destinations, quarantine); err != nil {
		t.Fatal(err)
	}
	for _, member := range target.Members {
		if _, err := os.Stat(destinations[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination %q remains: %v", member.NodeID, err)
		}
		if _, err := os.Stat(filepath.Join(quarantine, hashicorpStateNodeSuffix(member.NodeID))); err != nil {
			t.Fatalf("quarantine %q missing: %v", member.NodeID, err)
		}
	}
	if err := QuarantineHashiCorpTargetState(target, destinations, quarantine); err != nil {
		t.Fatalf("idempotent quarantine: %v", err)
	}
	if err := QuarantineHashiCorpTargetState(target, destinations, "   "); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("empty quarantine root accepted: %v", err)
	}
}

func TestMaterializeHashiCorpTargetStateRejectsSymlinkAndUnsafeMember(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "materialize-group", 12, authorityManifest.Source.Epoch, targetManifestMembers(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	sources, destinations := map[string]string{}, map[string]string{}
	for _, member := range target.Members {
		sources[member.NodeID] = filepath.Join(root, "source", member.NodeID)
		destinations[member.NodeID] = filepath.Join(root, "destination", member.NodeID)
		writeInventoryStateMember(t, sources[member.NodeID], target, member)
	}
	if err := os.Symlink("raft.db", filepath.Join(sources[target.Members[0].NodeID], "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := MaterializeHashiCorpTargetState(target, sources, destinations); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlink source accepted: %v", err)
	}
	stage := destinations[target.Members[0].NodeID] + ".compactfs-hashicorp-state-" + target.MigrationID + "-" + hashicorpStateNodeSuffix(target.Members[0].NodeID)
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed materialization left staging directory: %v", err)
	}
	target.Members[0].NodeID = "../escape"
	if _, err := MaterializeHashiCorpTargetState(target, sources, destinations); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unsafe member accepted: %v", err)
	}
}
