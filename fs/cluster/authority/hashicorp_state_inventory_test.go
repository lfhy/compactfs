package authority

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func writeInventoryStateMember(t *testing.T, directory string, target HashiCorpTargetManifest, member HashiCorpTargetMember) {
	t.Helper()
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	static := HashiCorpTargetStaticMembers(target)
	staticMembers := make([]hashicorpraft.Member, 0, len(static))
	for _, targetMember := range static {
		staticMembers = append(staticMembers, hashicorpraft.Member{ID: targetMember.NodeID, Address: targetMember.Address})
	}
	identity, err := hashicorpraft.EnsureIdentity(directory, hashicorpraft.IdentitySpec{
		ClusterID: target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID,
		Incarnation: member.Incarnation, Epoch: target.Epoch, GroupID: target.GroupID,
		Generation: target.Generation, Members: staticMembers,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(directory, "snapshots", "snapshots"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "raft.db"), []byte("durable-raft-store"), 0600); err != nil {
		t.Fatal(err)
	}
	marker := struct {
		Engine              string `json:"engine"`
		FormatVersion       uint32 `json:"format_version"`
		ClusterID           string `json:"cluster_id"`
		NodeID              string `json:"node_id"`
		PeerNodeID          string `json:"peer_node_id,omitempty"`
		Incarnation         string `json:"incarnation,omitempty"`
		Epoch               uint64 `json:"epoch,omitempty"`
		GroupID             string `json:"group_id,omitempty"`
		Generation          uint64 `json:"generation,omitempty"`
		ConfigurationSHA256 string `json:"configuration_sha256,omitempty"`
		State               string `json:"state"`
	}{identity.Engine, identity.FormatVersion, identity.ClusterID, identity.NodeID, identity.PeerNodeID, identity.Incarnation, identity.Epoch, identity.GroupID, identity.Generation, identity.ConfigurationSHA256, "complete"}
	raw, err := json.Marshal(marker)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "bootstrap-state.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestInspectHashiCorpTargetStateBindsEveryMemberReadOnly(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 15, 16, 17, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "inventory-group", 11, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 15, 16, 18, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	directories := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		directory := filepath.Join(root, member.NodeID)
		writeInventoryStateMember(t, directory, target, member)
		directories[member.NodeID] = directory
	}
	inventory, err := InspectHashiCorpTargetState(target, directories, time.Date(2026, 11, 25, 15, 16, 19, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpTargetState(target, inventory, directories); err != nil {
		t.Fatal(err)
	}
	if inventory.Members[0].IdentitySHA256 == "" || inventory.Members[0].StateSHA256 == "" {
		t.Fatalf("inventory omitted state digests: %+v", inventory.Members[0])
	}
	tamperedInventory := inventory
	tamperedInventory.Members = append([]HashiCorpTargetStateRecord(nil), inventory.Members...)
	tamperedInventory.Members[0].StateSHA256 = strings.Repeat("0", 64)
	if err := ValidateHashiCorpTargetStateInventory(target, tamperedInventory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered combined state digest accepted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "inventory.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("inspection unexpectedly wrote inventory: %v", err)
	}
	badInventory := inventory
	badInventory.Members = append([]HashiCorpTargetStateRecord(nil), inventory.Members...)
	badInventory.Members[0].StateSHA256 = strings.Repeat("0", 64)
	if err := ValidateHashiCorpTargetStateInventory(target, badInventory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered state digest accepted: %v", err)
	}

	if err := os.WriteFile(filepath.Join(directories[target.Members[0].NodeID], "raft.db"), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpTargetState(target, inventory, directories); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("tampered store accepted: %v", err)
	}
}

func TestInspectHashiCorpTargetStateRejectsMissingSymlinkAndIdentityMismatch(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "inventory-group", 11, authorityManifest.Source.Epoch, targetManifestMembers(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	directories := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		directory := filepath.Join(root, member.NodeID)
		writeInventoryStateMember(t, directory, target, member)
		directories[member.NodeID] = directory
	}
	missing := filepath.Join(directories[target.Members[0].NodeID], "bootstrap-state.json")
	if err := os.Remove(missing); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectHashiCorpTargetState(target, directories, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("missing bootstrap marker accepted: %v", err)
	}
	writeInventoryStateMember(t, directories[target.Members[0].NodeID], target, target.Members[0])
	if err := os.Remove(filepath.Join(directories[target.Members[1].NodeID], "raft.db")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(directories[target.Members[0].NodeID], "raft.db"), filepath.Join(directories[target.Members[1].NodeID], "raft.db")); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectHashiCorpTargetState(target, directories, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlink raft store accepted: %v", err)
	}
	if err := os.Remove(filepath.Join(directories[target.Members[1].NodeID], "raft.db")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directories[target.Members[1].NodeID], "raft.db"), []byte("durable-raft-store"), 0600); err != nil {
		t.Fatal(err)
	}
	identityPath := filepath.Join(directories[target.Members[2].NodeID], "engine-identity.json")
	raw, err := os.ReadFile(identityPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(identityPath, []byte(strings.Replace(string(raw), target.Members[2].NodeID, "other-node", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectHashiCorpTargetState(target, directories, time.Now().UTC()); !errors.Is(err, hashicorpraft.ErrIdentityUnknown) && !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("identity mismatch returned unexpected error: %v", err)
	}
}

func TestInspectHashiCorpTargetStateRejectsSymlinkAncestor(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "inventory-symlink-group", 11, authorityManifest.Source.Epoch, targetManifestMembers(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	directories := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		directory := filepath.Join(root, member.NodeID)
		writeInventoryStateMember(t, directory, target, member)
		directories[member.NodeID] = directory
	}
	realRoot := filepath.Join(t.TempDir(), "target-state")
	realMember := filepath.Join(realRoot, target.Members[0].NodeID)
	writeInventoryStateMember(t, realMember, target, target.Members[0])
	aliasRoot := filepath.Join(root, "alias")
	if err := os.Symlink(realRoot, aliasRoot); err != nil {
		t.Fatal(err)
	}
	directories[target.Members[0].NodeID] = filepath.Join(aliasRoot, target.Members[0].NodeID)
	if _, err := InspectHashiCorpTargetState(target, directories, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlink ancestor accepted: %v", err)
	}
}

func TestLoadHashiCorpTargetStateInventoryRequiresCanonicalBoundRecord(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 15, 20, 17, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "inventory-load-group", 11, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 15, 20, 18, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	directories := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		directory := filepath.Join(root, member.NodeID)
		writeInventoryStateMember(t, directory, target, member)
		directories[member.NodeID] = directory
	}
	inventory, err := InspectHashiCorpTargetState(target, directories, time.Date(2026, 11, 25, 15, 20, 19, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	inventoryPath := filepath.Join(root, "inventory.json")
	raw, err := json.Marshal(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(inventoryPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetStateInventory(inventoryPath, target)
	if err != nil || loaded.TargetDigest != inventory.TargetDigest {
		t.Fatalf("canonical inventory rejected: %+v err=%v", loaded, err)
	}
	if err := os.WriteFile(inventoryPath, append(raw, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetStateInventory(inventoryPath, target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("non-canonical inventory accepted: %v", err)
	}
	if err := os.Remove(inventoryPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "missing-inventory.json"), inventoryPath); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetStateInventory(inventoryPath, target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("inventory symlink accepted: %v", err)
	}
}

func TestHashiCorpTargetStateStableProjectionExcludesVolatileRaftBytes(t *testing.T) {
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 11, 25, 15, 16, 17, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "inventory-group", 11, authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 11, 25, 15, 16, 18, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	directories := make(map[string]string, len(target.Members))
	for _, member := range target.Members {
		directory := filepath.Join(root, member.NodeID)
		writeInventoryStateMember(t, directory, target, member)
		directories[member.NodeID] = directory
	}
	inspected, err := InspectHashiCorpTargetState(target, directories, time.Date(2026, 11, 25, 15, 16, 19, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	fullBefore, err := HashiCorpTargetStateInventorySHA256(target, inspected)
	if err != nil {
		t.Fatal(err)
	}
	stableBefore, err := HashiCorpTargetStateStableSHA256(target, inspected)
	if err != nil {
		t.Fatal(err)
	}

	// Serving writes and a graceful stop rewrite raft.db and may add a
	// snapshot. The full byte digest must change; the stable projection must
	// not.
	first := directories[target.Members[0].NodeID]
	if err := os.WriteFile(filepath.Join(first, "raft.db"), []byte("stopped-raft-store-with-a-new-term"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(first, "snapshots", "snapshots", "0000000000000001-0000000000000010"), []byte("snapshot"), 0600); err != nil {
		t.Fatal(err)
	}
	stopped, err := InspectHashiCorpTargetState(target, directories, time.Date(2026, 11, 25, 15, 16, 20, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	fullAfter, err := HashiCorpTargetStateInventorySHA256(target, stopped)
	if err != nil {
		t.Fatal(err)
	}
	stableAfter, err := HashiCorpTargetStateStableSHA256(target, stopped)
	if err != nil {
		t.Fatal(err)
	}
	if fullAfter == fullBefore {
		t.Fatal("full inventory digest ignored volatile Raft/snapshot bytes")
	}
	if stableAfter != stableBefore {
		t.Fatalf("stable projection changed across volatile Raft bytes: %q != %q", stableAfter, stableBefore)
	}

	// Identity and bootstrap marker bytes are part of the stable projection.
	for name, mutate := range map[string]func(*HashiCorpTargetStateRecord){
		"identity":  func(record *HashiCorpTargetStateRecord) { record.IdentitySHA256 = strings.Repeat("1", 64) },
		"bootstrap": func(record *HashiCorpTargetStateRecord) { record.BootstrapSHA256 = strings.Repeat("2", 64) },
	} {
		drifted := stopped
		drifted.Members = append([]HashiCorpTargetStateRecord(nil), stopped.Members...)
		mutate(&drifted.Members[0])
		drifted.Members[0].StateSHA256 = combinedStateDigest(drifted.Members[0].IdentitySHA256, drifted.Members[0].RaftStoreSHA256, drifted.Members[0].BootstrapSHA256, drifted.Members[0].SnapshotsSHA256)
		digest, err := HashiCorpTargetStateStableSHA256(target, drifted)
		if err != nil {
			t.Fatalf("%s drift digest: %v", name, err)
		}
		if digest == stableBefore {
			t.Fatalf("stable projection ignored %s drift", name)
		}
	}
}
