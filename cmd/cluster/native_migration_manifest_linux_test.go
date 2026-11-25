//go:build linux

package clusterruntime

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeMigrationManifestRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "manifest-target")
	path := filepath.Join(root, "native-migration.json")
	if err := os.WriteFile(target, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	_, err := readNativeMigrationManifest(path)
	if !errors.Is(err, ErrNativeMigration) {
		t.Fatalf("symlink manifest err=%v", err)
	}
}
