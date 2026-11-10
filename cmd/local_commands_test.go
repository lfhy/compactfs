package cmd_test

import (
	configcmd "github.com/lfhy/compactfs/cmd/config"
	mountcmd "github.com/lfhy/compactfs/cmd/mount"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/conf"
	"path/filepath"
	"testing"
)

func TestUncompressedConfigAndCLIBypassWorker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	config := configcmd.New()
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
				mount := mountcmd.New(conf.GatewayOptions{})
				if err := mount.Init(append(args, "/mnt/compactfs-test")...); err != nil {
					t.Fatal(err)
				}
				value, closeCodec, err := storage.OpenCodec(mount.Profile)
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
