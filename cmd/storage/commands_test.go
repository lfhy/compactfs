package storage

import (
	"os"
	"path/filepath"
	"testing"
)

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
