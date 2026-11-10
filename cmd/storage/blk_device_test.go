package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestBlockDeviceAliasCleanupPreservesReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "device")
	if err := os.Symlink("/dev/nbd0", path); err != nil {
		t.Fatal(err)
	}
	owned, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	// Replace the alias while preserving its inode, so inode reuse cannot
	// conceal whether cleanup correctly distinguishes the two objects.
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("keep replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	removeBlockAlias(path, owned)
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "keep replacement" {
		t.Fatalf("removed a replacement device path: %q %v", got, err)
	}
	removeBlockAlias(path+".old", owned)
	if _, err := os.Lstat(path + ".old"); !os.IsNotExist(err) {
		t.Fatalf("owned alias was not removed: %v", err)
	}
}
