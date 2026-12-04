package server

import (
	"path/filepath"
	"testing"
)

func TestMigrationAuthoritySeedCLIParsesPrepare(t *testing.T) {
	root := t.TempDir()
	var c Command
	err := c.Init("migration-authority-seed", "prepare", "--config=",
		"--authority-source", filepath.Join(root, "authority-source"),
		"--target-manifest", filepath.Join(root, "target.json"),
		"--source-fence-id", "11111111111111111111111111111111",
		"--source-membership", filepath.Join(root, "membership.json"),
		"--source-capture", filepath.Join(root, "source-capture.json"),
		"--conversion-receipt", filepath.Join(root, "conversion-receipt.json"),
		"--image-directory", filepath.Join(root, "image"),
		"--destination-state-dirs", filepath.Join(root, "destinations.json"),
		"--quarantine", filepath.Join(root, "quarantine"),
		"--inventory", filepath.Join(root, "inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	if c.migrationAuthoritySeed == nil || c.migrationAuthoritySeed.action != "prepare" {
		t.Fatalf("unexpected seed command: %+v", c.migrationAuthoritySeed)
	}
	if c.migrationAuthoritySeed.conversionReceipt != filepath.Join(root, "conversion-receipt.json") {
		t.Fatalf("conversion receipt path=%q", c.migrationAuthoritySeed.conversionReceipt)
	}
	if c.migrationAuthoritySeed.sourceCapture != filepath.Join(root, "source-capture.json") {
		t.Fatalf("source capture path=%q", c.migrationAuthoritySeed.sourceCapture)
	}
}

func TestMigrationAuthoritySeedCLIRejectsMissingInputs(t *testing.T) {
	var c Command
	if err := c.Init("migration-authority-seed", "prepare", "--config=", "--authority-source", "source"); err == nil {
		t.Fatal("incomplete seed command was accepted")
	}
}

func TestMigrationAuthoritySeedCLIRollbackRequiresSeedInventory(t *testing.T) {
	root := t.TempDir()
	var c Command
	err := c.Init("migration-authority-seed", "rollback", "--config=",
		"--target-manifest", filepath.Join(root, "target.json"),
		"--destination-state-dirs", filepath.Join(root, "destinations.json"),
		"--quarantine", filepath.Join(root, "quarantine"))
	if err == nil {
		t.Fatal("rollback without seed inventory was accepted")
	}
	if err := c.Init("migration-authority-seed", "rollback", "--config=",
		"--target-manifest", filepath.Join(root, "target.json"),
		"--destination-state-dirs", filepath.Join(root, "destinations.json"),
		"--quarantine", filepath.Join(root, "quarantine"),
		"--inventory", filepath.Join(root, "seed.json")); err != nil {
		t.Fatal(err)
	}
	if c.migrationAuthoritySeed == nil || c.migrationAuthoritySeed.action != "rollback" {
		t.Fatalf("unexpected rollback command: %+v", c.migrationAuthoritySeed)
	}
}

func TestMigrationAuthoritySeedCLISidecarRequiresEvidence(t *testing.T) {
	root := t.TempDir()
	var c Command
	if err := c.Init("migration-authority-seed", "sidecar", "--config=",
		"--target-manifest", filepath.Join(root, "target.json"),
		"--destination-state-dirs", filepath.Join(root, "destinations.json")); err == nil {
		t.Fatal("sidecar without authority, receipt and seed inventory was accepted")
	}
	if err := c.Init("migration-authority-seed", "sidecar", "--config=",
		"--authority-source", filepath.Join(root, "authority"),
		"--target-manifest", filepath.Join(root, "target.json"),
		"--conversion-receipt", filepath.Join(root, "receipt.json"),
		"--destination-state-dirs", filepath.Join(root, "destinations.json"),
		"--inventory", filepath.Join(root, "seed.json"),
		"--bundle", filepath.Join(root, "bundle.json")); err != nil {
		t.Fatal(err)
	}
	if c.migrationAuthoritySeed == nil || c.migrationAuthoritySeed.action != "sidecar" {
		t.Fatalf("unexpected sidecar command: %+v", c.migrationAuthoritySeed)
	}
}
