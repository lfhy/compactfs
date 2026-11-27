//go:build linux

package authority

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestHashiCorpInventoryRejectsSymlinkedParentBeforeReadOrPublish(t *testing.T) {
	f := newTransferIdempotenceFixture(t)
	outside := t.TempDir()
	root := t.TempDir()
	link := filepath.Join(root, "inventory-parent")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(link, "inventory.json")
	if _, err := LoadHashiCorpTargetStateInventory(path, f.target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked inventory parent was read: %v", err)
	}
	if err := PublishHashiCorpTargetStateInventory(path, f.target, f.inventory); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked inventory parent was published: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outside, "inventory.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("symlink target was modified: %v", err)
	}
}
