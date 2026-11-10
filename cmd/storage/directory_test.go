package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDirectoryPagingCLIAndConfigScopes(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, []byte("[storage]\ndirectory_page_size=64\n[block.storage]\ndirectory_page_size=32\n"), 0600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("--config", config, "/unused"); err != nil {
		t.Fatal(err)
	}
	if mount.opts.directoryPageSize != 64 {
		t.Fatal("mount did not use storage page size")
	}
	block := &blkCommand{}
	if err := block.Init("--config", config); err != nil {
		t.Fatal(err)
	}
	if block.storage.directoryPageSize != 32 {
		t.Fatal("block did not use block.storage page size")
	}
	if err := mount.Init("--config", config, "--directory-page-size", "17", "/unused"); err != nil || mount.opts.directoryPageSize != 17 {
		t.Fatalf("CLI precedence: %v", err)
	}
	for _, size := range []string{"0", "-1", "4097"} {
		if err := (&mountCommand{}).Init("--config", config, "--directory-page-size", size, "/unused"); err == nil {
			t.Fatal("invalid page size accepted", size)
		}
	}
}
