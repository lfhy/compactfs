package authority

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestExecuteHashiCorpTargetStateMigrationPublishesAndRollsBack(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 17, 20, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "transfer-group", 13, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 17, 20, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	manifestPath := filepath.Join(root, "target.json")
	if err := PublishHashiCorpTargetManifest(manifestPath, target); err != nil {
		t.Fatal(err)
	}
	sources, destinations := map[string]string{}, map[string]string{}
	for _, member := range target.Members {
		sources[member.NodeID] = filepath.Join(root, "source", member.NodeID)
		destinations[member.NodeID] = filepath.Join(root, "destination", member.NodeID)
		writeInventoryStateMember(t, sources[member.NodeID], target, member)
	}
	sourceInventory, err := InspectHashiCorpTargetState(target, sources, time.Date(2026, 11, 25, 17, 20, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	sourceInventoryPath := filepath.Join(root, "source-inventory.json")
	raw, err := json.Marshal(sourceInventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sourceInventoryPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(destinations[target.Members[0].NodeID]), 0700); err != nil {
		t.Fatal(err)
	}
	if err := copyHashiCorpStateTree(sources[target.Members[0].NodeID], destinations[target.Members[0].NodeID]); err != nil {
		t.Fatal(err)
	}
	destinationInventoryPath := filepath.Join(root, "destination-inventory.json")
	got, err := ExecuteHashiCorpTargetStateMigration(manifestPath, sourceInventoryPath, sources, destinations, destinationInventoryPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpTargetState(target, got, destinations); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetStateInventory(destinationInventoryPath, target)
	if err != nil || loaded.TargetDigest != target.TargetDigest {
		t.Fatalf("destination inventory=%+v err=%v", loaded, err)
	}
	if _, err := ExecuteHashiCorpTargetStateMigration(manifestPath, sourceInventoryPath, sources, destinations, destinationInventoryPath); err != nil {
		t.Fatalf("idempotent transfer: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sources[target.Members[0].NodeID], "raft.db"), []byte("changed-after-inventory"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExecuteHashiCorpTargetStateMigration(manifestPath, sourceInventoryPath, sources, destinations, filepath.Join(root, "tampered-inventory.json")); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("source change accepted: %v", err)
	}
	quarantine := filepath.Join(root, "quarantine")
	if err := os.MkdirAll(quarantine, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(destinations[target.Members[0].NodeID], filepath.Join(quarantine, hashicorpStateNodeSuffix(target.Members[0].NodeID))); err != nil {
		t.Fatal(err)
	}
	quarantinedFirst := filepath.Join(quarantine, hashicorpStateNodeSuffix(target.Members[0].NodeID))
	originalRaft, err := os.ReadFile(filepath.Join(quarantinedFirst, "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(quarantinedFirst, "raft.db"), []byte("tampered-quarantine"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpTargetStateMigration(manifestPath, destinationInventoryPath, destinations, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered partial quarantine was accepted: %v", err)
	}
	if err := os.WriteFile(filepath.Join(quarantinedFirst, "raft.db"), originalRaft, 0600); err != nil {
		t.Fatal(err)
	}
	if err := RollbackHashiCorpTargetStateMigration(manifestPath, destinationInventoryPath, destinations, quarantine); err != nil {
		t.Fatal(err)
	}
	for _, member := range target.Members {
		if _, err := os.Stat(destinations[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination %q remains after rollback: %v", member.NodeID, err)
		}
		if _, err := os.Stat(filepath.Join(quarantine, hashicorpStateNodeSuffix(member.NodeID))); err != nil {
			t.Fatalf("quarantine %q missing: %v", member.NodeID, err)
		}
	}
	if err := RollbackHashiCorpTargetStateMigration(manifestPath, destinationInventoryPath, destinations, quarantine); err != nil {
		t.Fatalf("idempotent rollback: %v", err)
	}
}

func TestExecuteHashiCorpTargetStateMigrationRejectsCrossTreeInventoryPaths(t *testing.T) {
	for _, test := range []struct {
		name string
		path func(f transferIdempotenceFixture) string
		call func(f transferIdempotenceFixture, path string) error
	}{
		{
			name: "destination inventory inside source",
			path: func(f transferIdempotenceFixture) string {
				return filepath.Join(f.sources[f.target.Members[0].NodeID], "published.json")
			},
			call: func(f transferIdempotenceFixture, path string) error {
				_, err := ExecuteHashiCorpTargetStateMigration(f.manifestPath, f.sourceInventory, f.sources, f.destinations, path)
				return err
			},
		},
		{
			name: "source inventory inside destination",
			path: func(f transferIdempotenceFixture) string {
				return filepath.Join(f.destinations[f.target.Members[0].NodeID], "source.json")
			},
			call: func(f transferIdempotenceFixture, path string) error {
				_, err := ExecuteHashiCorpTargetStateMigration(f.manifestPath, path, f.sources, f.destinations, f.publishedInventory)
				return err
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newTransferIdempotenceFixture(t)
			path := test.path(f)
			if err := test.call(f, path); !errors.Is(err, ErrMigrationMismatch) {
				t.Fatalf("cross-tree inventory path accepted: %v", err)
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected inventory path was created: %v", err)
			}
			for _, destination := range f.destinations {
				if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("rejected transfer created destination %q: %v", destination, err)
				}
			}
		})
	}
}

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

func TestQuarantineHashiCorpTargetStatePreflightsAllMembersBeforeRename(t *testing.T) {
	f := newTransferIdempotenceFixture(t)
	inventory, err := MaterializeHashiCorpTargetState(f.target, f.sources, f.destinations)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := f.target.Members[1]
	if err := os.WriteFile(filepath.Join(f.destinations[corrupt.NodeID], "raft.db"), []byte("corrupt-before-quarantine"), 0600); err != nil {
		t.Fatal(err)
	}
	quarantine := filepath.Join(t.TempDir(), "quarantine")
	want := make(map[string]HashiCorpTargetStateRecord, len(inventory.Members))
	for _, member := range inventory.Members {
		want[member.NodeID] = member
	}
	if err := quarantineHashiCorpTargetState(f.target, f.destinations, quarantine, want); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("corrupt member accepted: %v", err)
	}
	for _, member := range f.target.Members {
		if _, err := os.Stat(f.destinations[member.NodeID]); err != nil {
			t.Fatalf("member %q moved before complete preflight: %v", member.NodeID, err)
		}
		if _, err := os.Stat(filepath.Join(quarantine, hashicorpStateNodeSuffix(member.NodeID))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("member %q was quarantined after failed preflight: %v", member.NodeID, err)
		}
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
