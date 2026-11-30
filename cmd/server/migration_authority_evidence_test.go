package server

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrationAuthorityEvidenceRequiresCompleteInputs(t *testing.T) {
	var c Command
	if err := c.Init("migration-authority-evidence", "promote", "--config="); err == nil || !strings.Contains(err.Error(), "requires Authority destination") {
		t.Fatalf("incomplete evidence command accepted: %v", err)
	}
}

func TestMigrationAuthorityEvidenceParsesExplicitInputs(t *testing.T) {
	root := t.TempDir()
	var c Command
	if err := c.Init("migration-authority-evidence", "promote", "--config=",
		"--authority-destination", filepath.Join(root, "authority"),
		"--target-manifest", filepath.Join(root, "target.json"),
		"--conversion-receipt", filepath.Join(root, "receipt.json"),
		"--target-state-dirs", filepath.Join(root, "dirs.json"),
		"--inventory", filepath.Join(root, "inventory.json")); err != nil {
		t.Fatal(err)
	}
	if c.migrationAuthorityEvidence == nil || c.migrationAuthorityEvidence.action != "promote" || c.migrationAuthorityEvidence.targetManifest == "" {
		t.Fatalf("evidence command inputs were not parsed: %+v", c.migrationAuthorityEvidence)
	}
}
