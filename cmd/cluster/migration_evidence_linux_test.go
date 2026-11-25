//go:build linux

package clusterruntime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMigrationEvidenceReaderRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	link := filepath.Join(root, "evidence")
	if err := os.WriteFile(target, []byte("evidence"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readMigrationEvidenceFile(link); err == nil {
		t.Fatal("symlink evidence accepted")
	}
}
