package authority

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPublishHashiCorpConversionEvidencePromotesCompletedBundle(t *testing.T) {
	f := newConversionReceiptFixture(t)
	root := t.TempDir()
	source := filepath.Join(root, "source")
	destination := filepath.Join(root, "destination")
	if err := os.MkdirAll(destination, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destination, authorityMigrationFile), mustJSON(t, f.authority), 0600); err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(source, "receipt.json")
	inventoryPath := filepath.Join(source, "inventory.json")
	if err := PublishAuthorityConversionReceipt(receiptPath, f.receipt); err != nil {
		t.Fatal(err)
	}
	inventory := completeConversionEvidenceInventory(f.target)
	if err := PublishHashiCorpTargetStateInventory(inventoryPath, f.target, inventory); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpConversionEvidence(destination, f.authority, f.target, receiptPath, inventoryPath); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetManifest(HashiCorpTargetManifestPath(destination)); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthorityConversionReceipt(AuthorityConversionReceiptPath(destination)); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHashiCorpTargetStateInventory(AuthorityConversionInventoryPath(destination), f.target); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpConversionEvidence(destination, f.authority, f.target, receiptPath, inventoryPath); err != nil {
		t.Fatalf("idempotent evidence promotion: %v", err)
	}
}

func TestPublishHashiCorpConversionEvidencePreflightsAndRejectsSeedInventory(t *testing.T) {
	f := newConversionReceiptFixture(t)
	root := t.TempDir()
	destination := filepath.Join(root, "destination")
	if err := os.MkdirAll(destination, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destination, authorityMigrationFile), mustJSON(t, f.authority), 0600); err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "receipt.json")
	if err := PublishAuthorityConversionReceipt(receiptPath, f.receipt); err != nil {
		t.Fatal(err)
	}
	seedPath := filepath.Join(root, "seed.json")
	seed := HashiCorpAuthoritySeedInventory{Format: hashicorpAuthoritySeedInventoryFormat, FormatVersion: hashicorpAuthoritySeedInventoryVersion, MigrationID: f.target.MigrationID, TargetDigest: f.target.TargetDigest, CreatedAt: f.target.CreatedAt}
	for _, member := range f.target.Members {
		seed.Members = append(seed.Members, HashiCorpTargetStateRecord{NodeID: member.NodeID, IdentitySHA256: strings.Repeat("a", 64), RaftStoreSHA256: strings.Repeat("b", 64), BootstrapSHA256: strings.Repeat("c", 64), SnapshotsSHA256: strings.Repeat("d", 64), StateSHA256: combinedStateDigest(strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64))})
	}
	if err := PublishHashiCorpAuthoritySeedInventory(seedPath, f.target, seed); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpConversionEvidence(destination, f.authority, f.target, receiptPath, seedPath); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("initializing seed inventory accepted: %v", err)
	}
	for _, path := range []string{HashiCorpTargetManifestPath(destination), AuthorityConversionReceiptPath(destination), AuthorityConversionInventoryPath(destination)} {
		if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("preflight failure left %s: %v", path, statErr)
		}
	}
}

func TestPublishHashiCorpConversionEvidenceRejectsDestinationMigrationDrift(t *testing.T) {
	f := newConversionReceiptFixture(t)
	root := t.TempDir()
	destination := filepath.Join(root, "destination")
	if err := os.MkdirAll(destination, 0700); err != nil {
		t.Fatal(err)
	}
	drifted := f.authority
	drifted.CreatedAt = "2026-11-30T01:02:07Z"
	if err := os.WriteFile(filepath.Join(destination, authorityMigrationFile), mustJSON(t, drifted), 0600); err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "receipt.json")
	if err := PublishAuthorityConversionReceipt(receiptPath, f.receipt); err != nil {
		t.Fatal(err)
	}
	inventoryPath := filepath.Join(root, "inventory.json")
	if err := PublishHashiCorpTargetStateInventory(inventoryPath, f.target, completeConversionEvidenceInventory(f.target)); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpConversionEvidence(destination, f.authority, f.target, receiptPath, inventoryPath); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("destination migration drift accepted: %v", err)
	}
	for _, path := range []string{HashiCorpTargetManifestPath(destination), AuthorityConversionReceiptPath(destination), AuthorityConversionInventoryPath(destination)} {
		if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("destination drift left %s: %v", path, statErr)
		}
	}
}

func completeConversionEvidenceInventory(target HashiCorpTargetManifest) HashiCorpTargetStateInventory {
	members := make([]HashiCorpTargetStateRecord, 0, len(target.Members))
	for _, member := range target.Members {
		identity, raftStore, bootstrap, snapshots := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
		members = append(members, HashiCorpTargetStateRecord{NodeID: member.NodeID, IdentitySHA256: identity, RaftStoreSHA256: raftStore, BootstrapSHA256: bootstrap, SnapshotsSHA256: snapshots, SnapshotFiles: 1, SnapshotBytes: 1, StateSHA256: combinedStateDigest(identity, raftStore, bootstrap, snapshots)})
	}
	return HashiCorpTargetStateInventory{Format: hashicorpStateInventoryFormat, FormatVersion: hashicorpStateInventoryVersion, MigrationID: target.MigrationID, TargetDigest: target.TargetDigest, Members: members, CreatedAt: target.CreatedAt}
}
