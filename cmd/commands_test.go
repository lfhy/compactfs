package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/codec"
)

func TestUncompressedConfigAndCLIBypassWorker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	config := &configCommand{}
	if err := config.Init("set", "--config", path, "--key", "compression.codec", "--value", "none"); err != nil {
		t.Fatal(err)
	}
	if err := config.Run(); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"auto", "external", "local"} {
		for _, name := range []string{"", "raw", " NONE "} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				args := []string{"--config", path, "--worker-mode", mode, "--worker-binary", "/missing/compactfs-worker", "--worker-socket", "/missing/codec.sock"}
				if name != "" {
					args = append(args, "--codec", name)
				}
				mount := &mountCommand{}
				if err := mount.Init(append(args, "/mnt/compactfs-test")...); err != nil {
					t.Fatal(err)
				}
				value, closeCodec, err := mountCodec(mount.opts)
				if err != nil {
					t.Fatalf("none attempted to start or connect to a worker: %v", err)
				}
				defer closeCodec()
				if _, ok := value.(codec.Raw); !ok {
					t.Fatalf("none selected %T", value)
				}
			})
		}
	}
}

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
	if command.opts.prediction.mode != "deflate" || command.opts.prediction.sampleSize != "128KiB" || command.opts.prediction.ratio != 0.94 {
		t.Fatalf("prediction defaults: %+v", command.opts.prediction)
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

func TestWorkerPredictionConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("[worker]\ncheck = 'entropy'\nsample_size = '64KiB'\nentropy_threshold = 7.99\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("--config", path, "--worker-check", "none", "/mnt/compactfs-test"); err != nil {
		t.Fatal(err)
	}
	if mount.opts.prediction.mode != "none" || mount.opts.prediction.sampleSize != "64KiB" || mount.opts.prediction.entropy != 7.99 {
		t.Fatalf("mount prediction config: %+v", mount.opts.prediction)
	}
	worker := &workerCommand{}
	if err := worker.Init("--config", path, "--socket", "/tmp/compactfs-prediction-test.sock"); err != nil {
		t.Fatal(err)
	}
	if worker.opts.prediction.mode != "entropy" || worker.opts.prediction.sampleSize != "64KiB" {
		t.Fatalf("worker prediction config: %+v", worker.opts.prediction)
	}
	if err := worker.Init("--config", path, "--socket", "/tmp/compactfs-prediction-test.sock", "--deflate-ratio", "NaN"); err == nil {
		t.Fatal("invalid prediction threshold accepted")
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

func TestReadConfigAndCLI(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("[read]\ncache_bytes = '64MiB'\nworkers = 2\nahead = 3\nraw_refill = false\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &mountCommand{}
	if err := c.Init("--config", path, "/mnt/test"); err != nil {
		t.Fatal(err)
	}
	if c.opts.readCacheText != "64MiB" || c.opts.readWorkers != 2 || c.opts.readAhead != 3 || c.opts.readRawRefill {
		t.Fatalf("read config ignored: %+v", c.opts)
	}
	if err := c.Init("--config", path, "--read-cache-bytes", "0", "--read-ahead", "0", "--read-raw-refill=true", "/mnt/test"); err != nil || c.opts.readCacheText != "0" || c.opts.readAhead != 0 || !c.opts.readRawRefill {
		t.Fatalf("read CLI override failed: %v", err)
	}
	for _, args := range [][]string{{"--read-workers", "0"}, {"--read-ahead", "-1"}, {"--read-cache-bytes", "garbage"}} {
		if err := c.Init(append([]string{"--config", path}, append(args, "/mnt/test")...)...); err == nil {
			t.Fatalf("invalid read setting accepted: %v", args)
		}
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
