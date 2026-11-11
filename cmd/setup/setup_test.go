package setup

import (
	"bytes"
	"context"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
	"github.com/pelletier/go-toml/v2"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSetupAllLayoutsRoundTrip(t *testing.T) {
	for _, level := range []string{"single", "raid0", "raid1", "raid5", "raid6", "raid10", "raid50", "raid60", "ec"} {
		t.Run(level, func(t *testing.T) {
			root := t.TempDir()
			file := filepath.Join(root, "volume.toml")
			command := &Command{}
			if err := command.Init("-c", file, "--yes", "--config-only", "--level", level); err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			if err := command.run(strings.NewReader(""), &output); err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(file)
			if err != nil || info.Mode().Perm() != 0600 {
				t.Fatalf("private config: %v %v", info, err)
			}
			mount := &mountCommand{}
			if err := mount.Init("-c", file); err != nil {
				t.Fatal(err)
			}
			if !mount.config.Daemon || mount.config.Foreground || mount.config.Mountpoint != filepath.Join(command.root, "mnt") {
				t.Fatal("setup mount defaults lost")
			}
			if level != "single" {
				a := mount.config.Profile.Array
				if a.Level != level || a.ID == "" || len(a.Members) != command.defaultMemberCount() {
					t.Fatalf("array roundtrip: %+v", a)
				}
				if _, err := a.Open(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			original, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var generated struct {
				Storage struct {
					StatFSMode string `toml:"statfs_mode"`
				} `toml:"storage"`
			}
			if err := toml.Unmarshal(original, &generated); err != nil {
				t.Fatal(err)
			}
			if generated.Storage.StatFSMode != "logical" || mount.value("statfs-mode") != "logical" {
				t.Fatal("setup did not persist the logical capacity default")
			}
			if err := command.run(strings.NewReader(""), io.Discard); err == nil {
				t.Fatal("overwrote config")
			}
			now, _ := os.ReadFile(file)
			if !bytes.Equal(original, now) {
				t.Fatal("existing config changed")
			}
		})
	}
}

func TestSetupStatFSModeRoundTrip(t *testing.T) {
	for _, mode := range []string{"logical", " PHYSICAL ", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "volume.toml")
			command := &Command{}
			if err := command.Init("-c", file, "--yes", "--config-only", "--statfs-mode", mode); err != nil {
				t.Fatal(err)
			}
			err := command.run(strings.NewReader(""), io.Discard)
			if mode == "unknown" {
				if err == nil || !strings.Contains(err.Error(), "statfs-mode") {
					t.Fatalf("invalid mode accepted: %v", err)
				}
				if _, err := os.Stat(file); !os.IsNotExist(err) {
					t.Fatalf("invalid mode published config: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			mount := &mountCommand{}
			if err := mount.Init("-c", file); err != nil {
				t.Fatal(err)
			}
			if got, want := mount.value("statfs-mode"), strings.ToLower(strings.TrimSpace(mode)); got != want {
				t.Fatalf("generated capacity mode: got %q want %q", got, want)
			}
		})
	}
}

func TestSetupHybridInteractiveAndEOF(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "interactive.toml")
	c := &Command{}
	if err := c.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	// root, mountpoint, level, count, local + S3, S3 options, codec,
	// metadata engine, cache path, cache bytes and quota.
	input := strings.Join([]string{filepath.Join(root, "state"), filepath.Join(root, "mnt"), "raid1", "2",
		filepath.Join(root, "disk"), "s3://bucket/tenant", "https://s3.example.com", "region-1", "path",
		"gzip", "pebble", "none", "64MiB", "8GiB", "false"}, "\n") + "\n"
	c.configOnly = true
	if err := c.run(strings.NewReader(input), io.Discard); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	if mount.config.Profile.Array.Members[1].S3.Endpoint != "https://s3.example.com" || mount.config.Profile.Array.Members[1].S3.AddressingStyle != "path" || mount.value("metadata-engine") != "pebble" || mount.config.Profile.Settings().CachePath != "" || mount.value("quota") != "8GiB" {
		t.Fatal("interactive choices lost")
	}
	c = &Command{}
	eof := filepath.Join(root, "eof.toml")
	if err := c.Init("-c", eof); err != nil {
		t.Fatal(err)
	}
	if err := c.run(strings.NewReader(""), io.Discard); err == nil {
		t.Fatal("EOF silently accepted")
	}
	if _, err := os.Stat(eof); !os.IsNotExist(err) {
		t.Fatal("EOF published config")
	}
}

func TestSetupInitializesNewVolumeAndRefusesExistingMetadata(t *testing.T) {
	for _, alias := range []string{"setup"} {
		t.Run(alias, func(t *testing.T) {
			root := t.TempDir()
			file := filepath.Join(root, "volume.toml")
			state := filepath.Join(root, "state")
			if err := runSetupCommand([]string{"--yes", "-c", file, "--root", state, "--codec", "none", "--cache", "none"}); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(state, "metadata.db")); err != nil {
				t.Fatal(err)
			}
			before, _ := os.ReadFile(filepath.Join(state, "metadata.db"))
			c := &Command{}
			if err := c.Init("-c", filepath.Join(root, "other.toml"), "--yes", "--root", state); err != nil {
				t.Fatal(err)
			}
			if err := c.run(strings.NewReader(""), io.Discard); err == nil {
				t.Fatal("reformatted existing metadata")
			}
			after, _ := os.ReadFile(filepath.Join(state, "metadata.db"))
			if !bytes.Equal(before, after) {
				t.Fatal("existing metadata modified")
			}
		})
	}
	for _, args := range [][]string{
		{"--level", "ec", "--data-shards", "99999"},
		{"--level", "raid1", "--members", "memory"},
		{"--level", "raid50", "--members", "memory,memory,memory"},
		{"--level", "single", "--members", "memory,memory"},
	} {
		file := filepath.Join(t.TempDir(), "invalid.toml")
		c := &Command{}
		if err := c.Init(append([]string{"-c", file, "--yes"}, args...)...); err != nil {
			t.Fatal(err)
		}
		if err := c.run(strings.NewReader(""), io.Discard); err == nil {
			t.Fatalf("accepted invalid setup %v", args)
		}
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Fatal("invalid setup published config")
		}
	}
}

func TestMountConfigDaemonAndFullOverrides(t *testing.T) {
	file := filepath.Join(t.TempDir(), "volume.toml")
	c := &Command{}
	if err := c.Init("-c", file, "--yes", "--config-only"); err != nil {
		t.Fatal(err)
	}
	if err := c.run(strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	point := filepath.Join(t.TempDir(), "point")
	if err := mount.Init(point, "-c", file, "--foreground", "--codec", "none", "--worker-mode", "local",
		"--chunk-size", "1MiB", "--chunking", "fixed", "--workers", "3", "--write-queue", "7",
		"--metadata-engine", "pebble", "--read-workers", "2", "--read-ahead", "0",
		"--sync-mode", "backend", "--quota", "9GiB", "--max-write", "131072"); err != nil {
		t.Fatal(err)
	}
	o := mount.config
	value := mount.value
	if o.Mountpoint != point || !o.Foreground || o.Profile.CodecName() != "none" || value("worker-mode") != "local" ||
		value("chunk-size") != "1MiB" || o.Profile.Workers() != 3 || value("write-queue") != "7" || value("metadata-engine") != "pebble" ||
		value("read-workers") != "2" || value("read-ahead") != "0" || o.Profile.Settings().SyncMode != "backend" || value("quota") != "9GiB" || o.Profile.MaxWrite != 131072 {
		t.Fatal("full mount parameters were lost")
	}
	empty := filepath.Join(t.TempDir(), "empty.toml")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := mount.Init("-c", empty, "--mountpoint", point); err != nil || !mount.config.Daemon {
		t.Fatalf("explicit config daemon default: %v", err)
	}
	if err := mount.Init("-c", empty, "--daemon=false", point); err != nil || mount.config.Daemon {
		t.Fatalf("daemon override: %v", err)
	}
	if err := mount.Init(point); err != nil || mount.config.Daemon {
		t.Fatalf("plain CLI should stay foreground: %v", err)
	}
	if err := mount.Init("-c", filepath.Join(t.TempDir(), "missing.toml"), point); err == nil {
		t.Fatal("missing explicit config accepted")
	}
}

func TestSetupConfigOnlyMixedS3AndMemory(t *testing.T) {
	file := filepath.Join(t.TempDir(), "hybrid.toml")
	c := &Command{}
	if err := c.Init("-c", file, "--yes", "--config-only", "--level", "raid5", "--members", "local:"+filepath.Join(t.TempDir(), "objects")+",s3://bucket/test,memory"); err != nil {
		t.Fatal(err)
	}
	if err := c.run(strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	m := &mountCommand{}
	if err := m.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	if len(m.config.Profile.Array.Members) != 3 || m.config.Profile.Array.Members[2].Type != "memory" {
		t.Fatal("mixed members missing")
	}
	// Validation does not open S3 or require real cloud credentials.
	if err := m.config.Profile.Array.Validate(); err != nil {
		t.Fatal(err)
	}
}

func runSetupCommand(args []string) error {
	command := &Command{}
	if err := command.Init(args...); err != nil {
		return err
	}
	return command.Run()
}

// Retain parsed flags for spelling-sensitive shared-schema assertions without
// exposing Profile's private command configuration.
type mountCommand struct {
	config *storage.MountConfig
	flags  *lfhflag.FlagSet
}

func (c *mountCommand) Init(args ...string) error {
	var err error
	c.config, c.flags, err = storage.ParseMount("compactfs mount", args, conf.GatewayOptions{})
	return err
}
func (c *mountCommand) value(name string) string { return c.flags.Lookup(name).Value.String() }
