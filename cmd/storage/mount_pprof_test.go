package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/conf"
)

func TestMountPprofListenerFlags(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	parsed, _, err := ParseMount("compactfs mount", []string{
		"--config", config, "--foreground",
		"--pprof-listen", "127.0.0.1:39091", "--pprof-block", "--pprof-mutex",
		"/mnt/compactfs-test",
	}, conf.GatewayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if parsed.PprofListen != "127.0.0.1:39091" || !parsed.PprofBlock || !parsed.PprofMutex {
		t.Fatalf("pprof config: %+v", parsed)
	}
	for _, args := range [][]string{
		{"--config", config, "--pprof-block", "/mnt/compactfs-test"},
		{"--config", config, "--pprof-mutex", "/mnt/compactfs-test"},
		{"--config", config, "--pprof-listen", "0.0.0.0:39091", "/mnt/compactfs-test"},
		{"--config", config, "--pprof-listen", "localhost:39091", "/mnt/compactfs-test"},
	} {
		if _, _, err := ParseMount("compactfs mount", args, conf.GatewayOptions{}); err == nil {
			t.Fatalf("ParseMount(%v) accepted", args)
		}
	}
}
