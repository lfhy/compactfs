package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultConfigPath(t *testing.T) {
	path, err := DefaultConfigPath()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(filepath.ToSlash(path), "/.compactfs/config.toml") {
		t.Fatalf("default config path = %q", path)
	}
}

func TestMountWorkerDefaultsAndConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	command := &mountCommand{}
	if err := command.Init("--config", path, "/mnt/compactfs-test"); err != nil {
		t.Fatal(err)
	}
	if command.opts.workerMode != "auto" || command.opts.workerProcs != 4 {
		t.Fatalf("worker defaults: %+v", command.opts)
	}
	if err := os.WriteFile(path, []byte("[worker]\nmode = 'external'\nsocket = '/tmp/compactfs-test.sock'\nmax_procs = 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := command.Init("--config", path, "/mnt/compactfs-test"); err != nil {
		t.Fatal(err)
	}
	if command.opts.workerMode != "external" || command.opts.workerProcs != 2 || command.opts.workerSocket != "/tmp/compactfs-test.sock" {
		t.Fatalf("worker config: %+v", command.opts)
	}
}

func TestParseBytes(t *testing.T) {
	tests := []struct {
		input string
		want  int64
	}{
		{"0", 0},
		{"1KiB", 1 << 10},
		{"1.5GiB", 3 * (1 << 29)},
		{"2GB", 2 * 1000 * 1000 * 1000},
		{"unlimited", 0},
	}
	for _, test := range tests {
		got, err := ParseBytes(test.input)
		if err != nil || got != test.want {
			t.Errorf("ParseBytes(%q) = %d, %v; want %d", test.input, got, err, test.want)
		}
	}
	if _, err := ParseBytes("-1GiB"); err == nil {
		t.Fatal("negative quota was accepted")
	}
}

func TestQuotaSetWritesConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compactfs.toml")
	command := &quotaCommand{}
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

func TestConfigSetWritesStorageAndQuota(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	command := &configCommand{}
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
