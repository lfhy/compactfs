//go:build linux

package authority

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPublishHashiCorpTargetManifestRejectsSymlinkedAncestor(t *testing.T) {
	f := newTransferIdempotenceFixture(t)
	outside := t.TempDir()
	root := t.TempDir()
	link := filepath.Join(root, "manifest-parent")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(link, "target.json")
	if err := PublishHashiCorpTargetManifest(path, f.target); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("symlinked manifest ancestor was accepted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outside, "target.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("symlink target was modified: %v", err)
	}
}
