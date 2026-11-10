package clustercli

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStorageNodesAcceptShortConfigAlias(t *testing.T) {
	serviceConfigHome(t)
	path := filepath.Join(t.TempDir(), "empty.toml")
	serviceConfigWrite(t, path, "")
	for _, role := range []string{"data", "compress"} {
		t.Run(role, func(t *testing.T) {
			c := &serverCommand{}
			if err := c.Init(role, "-c", path, "--cluster-config", "unused.json"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func serviceConfigHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	directory := filepath.Join(home, ".compactfs")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	return directory
}

func serviceConfigWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}
