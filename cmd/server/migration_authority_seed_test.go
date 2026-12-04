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

func TestMigrationAuthoritySeedCLIRejectsActionScopedFlags(t *testing.T) {
	root := t.TempDir()
	cases := []struct {
		name  string
		base  []string
		flag  string
		value string
	}{
		{name: "prepare bundle", base: []string{"prepare", "--authority-source", "source", "--target-manifest", "target", "--source-fence-id", "fence", "--image-directory", "image", "--destination-state-dirs", "dest", "--quarantine", "quarantine"}, flag: "bundle", value: "bundle"},
		{name: "rollback authority source", base: []string{"rollback", "--target-manifest", "target", "--destination-state-dirs", "dest", "--quarantine", "quarantine", "--inventory", "inventory"}, flag: "authority-source", value: "source"},
		{name: "rollback source fence", base: []string{"rollback", "--target-manifest", "target", "--destination-state-dirs", "dest", "--quarantine", "quarantine", "--inventory", "inventory"}, flag: "source-fence-id", value: "fence"},
		{name: "rollback source membership", base: []string{"rollback", "--target-manifest", "target", "--destination-state-dirs", "dest", "--quarantine", "quarantine", "--inventory", "inventory"}, flag: "source-membership", value: "membership"},
		{name: "rollback source capture", base: []string{"rollback", "--target-manifest", "target", "--destination-state-dirs", "dest", "--quarantine", "quarantine", "--inventory", "inventory"}, flag: "source-capture", value: "capture"},
		{name: "rollback receipt", base: []string{"rollback", "--target-manifest", "target", "--destination-state-dirs", "dest", "--quarantine", "quarantine", "--inventory", "inventory"}, flag: "conversion-receipt", value: "receipt"},
		{name: "rollback image", base: []string{"rollback", "--target-manifest", "target", "--destination-state-dirs", "dest", "--quarantine", "quarantine", "--inventory", "inventory"}, flag: "image-directory", value: "image"},
		{name: "rollback bundle", base: []string{"rollback", "--target-manifest", "target", "--destination-state-dirs", "dest", "--quarantine", "quarantine", "--inventory", "inventory"}, flag: "bundle", value: "bundle"},
		{name: "sidecar source fence", base: []string{"sidecar", "--authority-source", "source", "--target-manifest", "target", "--conversion-receipt", "receipt", "--destination-state-dirs", "dest", "--inventory", "inventory", "--bundle", "bundle"}, flag: "source-fence-id", value: "fence"},
		{name: "sidecar source membership", base: []string{"sidecar", "--authority-source", "source", "--target-manifest", "target", "--conversion-receipt", "receipt", "--destination-state-dirs", "dest", "--inventory", "inventory", "--bundle", "bundle"}, flag: "source-membership", value: "membership"},
		{name: "sidecar source capture", base: []string{"sidecar", "--authority-source", "source", "--target-manifest", "target", "--conversion-receipt", "receipt", "--destination-state-dirs", "dest", "--inventory", "inventory", "--bundle", "bundle"}, flag: "source-capture", value: "capture"},
		{name: "sidecar image", base: []string{"sidecar", "--authority-source", "source", "--target-manifest", "target", "--conversion-receipt", "receipt", "--destination-state-dirs", "dest", "--inventory", "inventory", "--bundle", "bundle"}, flag: "image-directory", value: "image"},
		{name: "sidecar quarantine", base: []string{"sidecar", "--authority-source", "source", "--target-manifest", "target", "--conversion-receipt", "receipt", "--destination-state-dirs", "dest", "--inventory", "inventory", "--bundle", "bundle"}, flag: "quarantine", value: filepath.Join(root, "quarantine")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"migration-authority-seed"}, tc.base...)
			args = append(args, "--config=", "--"+tc.flag, tc.value)
			var c Command
			if err := c.Init(args...); err == nil {
				t.Fatalf("accepted action-scoped --%s", tc.flag)
			}
		})
	}
}
