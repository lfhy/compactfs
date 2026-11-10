package setup

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
)

func TestSPDKSetupConfigOnlyDoesNotOpenStorage(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", root)
	path := filepath.Join(root, "volume.toml")
	state := filepath.Join(root, "state")
	command := New()
	if err := command.Init("--yes", "--config-only", "-c", path, "--root", state,
		"--backend-type", "spdk", "--spdk-socket", "~/native.sock", "--spdk-max-conns", "64", "--spdk-expected-identity", "native-store"); err != nil {
		t.Fatal(err)
	}
	if err := command.run(strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	parsed, _, err := storage.ParseMount("compactfs mount", []string{"-c", path, "--foreground"}, conf.GatewayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	options := parsed.Profile
	if options.Kind != "spdk" || options.SPDK.Socket != filepath.Join(root, "native.sock") || options.SPDK.MaxConns != 64 || options.SPDK.ExpectedIdentity != "native-store" {
		t.Fatalf("SPDK output config: %+v", options.BackendConfig)
	}
	if len(options.Array.Members) != 0 || len(command.members) != 0 {
		t.Fatal("SPDK setup generated local array members")
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Fatalf("config-only initialized storage: %v", err)
	}
}

func TestSPDKSetupUnavailableServiceKeepsConfiguration(t *testing.T) {
	root := t.TempDir()
	path, state := filepath.Join(root, "volume.toml"), filepath.Join(root, "state")
	command := New()
	if err := command.Init("--yes", "-c", path, "--root", state, "--backend-type", "spdk", "--spdk-socket", filepath.Join(root, "missing.sock")); err != nil {
		t.Fatal(err)
	}
	if err := command.run(strings.NewReader(""), io.Discard); err == nil || !strings.Contains(err.Error(), "配置已保留") {
		t.Fatalf("unavailable service: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("initialization failure lost the configuration", err)
	}
	for _, name := range []string{"metadata.db", "backend", "members"} {
		if _, err := os.Stat(filepath.Join(state, name)); !os.IsNotExist(err) {
			t.Fatalf("SPDK failure created %s: %v", name, err)
		}
	}
}

func TestSPDKSetupRejectsMixedGeometryAndInvalidClientOptions(t *testing.T) {
	for _, extra := range [][]string{
		{"--level", "raid0"}, {"--members", "memory"}, {"--data-shards", "1"},
		{"--spdk-socket", "relative.sock"}, {"--spdk-max-conns", "-1"}, {"--spdk-max-conns", "1025"},
	} {
		t.Run(strings.Join(extra, " "), func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "volume.toml")
			args := []string{"--yes", "--config-only", "-c", path, "--backend-type", "spdk", "--spdk-socket", filepath.Join(root, "native.sock")}
			command := New()
			if err := command.Init(append(args, extra...)...); err != nil {
				t.Fatal(err)
			}
			if err := command.run(strings.NewReader(""), io.Discard); err == nil {
				t.Fatal("accepted invalid SPDK setup")
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatal("invalid setup published a configuration")
			}
		})
	}
}
