package clusterruntime

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestParseProcessCommandRejectsSymlinkToShell(t *testing.T) {
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skipf("shell unavailable: %v", err)
	}
	link := filepath.Join(t.TempDir(), "fence-helper")
	if err := os.Symlink(shell, link); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	raw, err := json.Marshal([]string{link, "-c", "true"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseProcessCommand(string(raw)); err == nil {
		t.Fatal("symlink to shell was accepted")
	}
}
