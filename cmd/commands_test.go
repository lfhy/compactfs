package cmd

import (
	"os"
	"path/filepath"
	"testing"
)

// Dispatch aliases stay covered at the public process entry, while storage
// ownership and refusal to overwrite are tested in the storage package.
func TestSetupAliasesInitializeNewVolume(t *testing.T) {
	for _, alias := range []string{"setup", "new", "mkfs"} {
		t.Run(alias, func(t *testing.T) {
			root := t.TempDir()
			if err := Main([]string{alias, "--yes", "-c", filepath.Join(root, "volume.toml"), "--root", filepath.Join(root, "state"), "--codec", "none", "--cache", "none"}); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(root, "state", "metadata.db")); err != nil {
				t.Fatal(err)
			}
		})
	}
}
