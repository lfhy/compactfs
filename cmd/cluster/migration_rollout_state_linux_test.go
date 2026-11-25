//go:build linux

package clusterruntime

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMigrationRolloutStateRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "state-target")
	path := filepath.Join(root, "state")
	if err := os.WriteFile(target, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	_, exists, err := readMigrationRolloutState(path)
	if exists || !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("symlink state exists=%t err=%v", exists, err)
	}
}
