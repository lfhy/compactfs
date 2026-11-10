package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigSetWritesStorageAndQuota(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	command := &Command{}
	if err := command.Init("set", "--config", path, "--backend", "/data/backend", "--quota", "4GiB"); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	content := string(data)
	if !strings.Contains(content, "backend = '/data/backend'") || !strings.Contains(content, "quota_bytes = 4294967296") {
		t.Fatalf("config = %q", content)
	}
}
