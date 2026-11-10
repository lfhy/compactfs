package quota

import (
	"os"
	"path/filepath"
	"testing"
)

func TestQuotaSetWritesConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compactfs.toml")
	command := &Command{}
	if err := command.Init("set", "--config", path, "--limit", "2GiB"); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "[fuse]\nquota_bytes = 2147483648\n" {
		t.Fatalf("config = %q", data)
	}
}
