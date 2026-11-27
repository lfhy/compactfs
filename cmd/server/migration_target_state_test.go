package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMigrationTargetStateCLIParsesTransferAndRollback(t *testing.T) {
	root := t.TempDir()
	base := []string{
		"--config=", "--target-manifest", filepath.Join(root, "target.json"),
		"--source-inventory", filepath.Join(root, "source-inventory.json"),
		"--source-state-dirs", filepath.Join(root, "source-dirs.json"),
		"--destination-state-dirs", filepath.Join(root, "destination-dirs.json"),
		"--destination-inventory", filepath.Join(root, "destination-inventory.json"),
	}
	var transfer Command
	if err := transfer.Init(append([]string{"migration-target-state", "transfer"}, base...)...); err != nil {
		t.Fatal(err)
	}
	if transfer.migrationTargetState == nil || transfer.migrationTargetState.action != "transfer" {
		t.Fatalf("unexpected transfer command: %+v", transfer.migrationTargetState)
	}
	var rollback Command
	rollbackArgs := append([]string{"migration-target-state", "rollback"}, base...)
	rollbackArgs = append(rollbackArgs, "--quarantine", filepath.Join(root, "quarantine"))
	if err := rollback.Init(rollbackArgs...); err != nil {
		t.Fatal(err)
	}
	if rollback.migrationTargetState == nil || rollback.migrationTargetState.action != "rollback" {
		t.Fatalf("unexpected rollback command: %+v", rollback.migrationTargetState)
	}
}

func TestMigrationTargetStateCLIRejectsMissingActionInputs(t *testing.T) {
	var c Command
	if err := c.Init("migration-target-state", "transfer", "--config=", "--target-manifest", "target.json", "--destination-state-dirs", "dest.json"); err == nil {
		t.Fatal("incomplete transfer was accepted")
	}
	if err := c.Init("migration-target-state", "rollback", "--config=", "--target-manifest", "target.json", "--destination-state-dirs", "dest.json", "--destination-inventory", "inventory.json"); err == nil {
		t.Fatal("rollback without quarantine was accepted")
	}
}

func TestMigrationTargetStateCLIUsesCanonicalDirectoryMapLoader(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "dirs.json")
	canonical := []byte(`{"target-a":"/srv/target-a"}`)
	if err := os.WriteFile(path, canonical, 0600); err != nil {
		t.Fatal(err)
	}
	if dirs, err := loadHashiCorpTargetStateDirectories(path); err != nil || dirs["target-a"] != "/srv/target-a" {
		t.Fatalf("canonical map failed: dirs=%v err=%v", dirs, err)
	}
	if err := os.WriteFile(path, []byte(`{"target-a":"/one","target-a":"/two"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadHashiCorpTargetStateDirectories(path); err == nil {
		t.Fatal("duplicate directory map key was accepted")
	}
}

func TestLoadHashiCorpTargetStateDirectoriesRejectsFinalSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target.json")
	link := filepath.Join(root, "dirs.json")
	if err := os.WriteFile(target, []byte(`{"target-a":"/srv/target-a"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if _, err := loadHashiCorpTargetStateDirectories(link); err == nil {
		t.Fatal("final symlink was accepted")
	}
}

func TestLoadHashiCorpTargetStateDirectoriesRejectsAncestorSymlink(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(root, "outside")
	if err := os.MkdirAll(outside, 0700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(outside, "dirs.json")
	if err := os.WriteFile(target, []byte(`{"target-a":"/srv/target-a"}`), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "redirect")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if _, err := loadHashiCorpTargetStateDirectories(filepath.Join(link, "dirs.json")); err == nil {
		t.Fatal("ancestor symlink was accepted")
	}
}
