//go:build linux

package authority

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestQuarantineHashiCorpTargetStateRejectsSymlinkedAncestor(t *testing.T) {
	f := newTransferIdempotenceFixture(t)
	if _, err := MaterializeHashiCorpTargetState(f.target, f.sources, f.destinations); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	root := t.TempDir()
	link := filepath.Join(root, "quarantine-parent")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	quarantine := filepath.Join(link, "target")
	if err := QuarantineHashiCorpTargetState(f.target, f.destinations, quarantine); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked quarantine ancestor was accepted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outside, "target")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("symlink target was modified: %v", err)
	}
	for node, directory := range f.destinations {
		if _, err := os.Stat(directory); err != nil {
			t.Fatalf("destination %q moved after rejected quarantine: %v", node, err)
		}
	}
}
