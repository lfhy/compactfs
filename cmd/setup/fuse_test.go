package setup

import (
	mountcmd "github.com/lfhy/compactfs/cmd/mount"
	"github.com/lfhy/compactfs/conf"
	"github.com/pelletier/go-toml/v2"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestSetupAllowOtherDefaultAndOverrides(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want bool
	}{
		{"default", nil, os.Geteuid() == 0},
		{"enabled", []string{"--allow-other=true"}, true},
		{"disabled", []string{"--allow-other=false"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "volume.toml")
			setup := &Command{}
			if err := setup.Init(append([]string{"--yes", "--config-only", "-c", file}, tc.args...)...); err != nil {
				t.Fatal(err)
			}
			if err := setup.run(strings.NewReader(""), io.Discard); err != nil {
				t.Fatal(err)
			}
			mount := mountcmd.New(conf.GatewayOptions{})
			if err := mount.Init("-c", file); err != nil {
				t.Fatal(err)
			}
			if mount.Profile.AllowOther != tc.want || !mount.Profile.DefaultPermissions {
				t.Fatalf("saved config: allow_other=%t want=%t default_permissions=%t", mount.Profile.AllowOther, tc.want, mount.Profile.DefaultPermissions)
			}
			if err := mount.Init("-c", file, "--allow-other="+strconv.FormatBool(!tc.want)); err != nil {
				t.Fatal(err)
			}
			if mount.Profile.AllowOther == tc.want {
				t.Fatal("explicit CLI did not override saved config")
			}
		})
	}
}

func TestSetupPersistsFusePermissions(t *testing.T) {
	file := filepath.Join(t.TempDir(), "volume.toml")
	c := &Command{}
	if err := c.Init("--yes", "--config-only", "-c", file, "--uid=1001", "--gid=1002", "--umask=077", "--fmask=111", "--dmask=000", "--allow-other"); err != nil {
		t.Fatal(err)
	}
	if err := c.run(strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	mount := mountcmd.New(conf.GatewayOptions{})
	if err := mount.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	opts, err := mount.Profile.FUSEConfig.Options()
	if err != nil || opts.UID == nil || *opts.UID != 1001 || opts.GID == nil || *opts.GID != 1002 || opts.Umask != 0o077 || opts.Fmask != 0o111 || !opts.Mount.AllowOther || opts.DisablePermissions {
		t.Fatalf("setup roundtrip: %+v %v", opts, err)
	}
	invalid := filepath.Join(t.TempDir(), "invalid.toml")
	if err := c.Init("--yes", "--config-only", "-c", invalid, "--umask=888"); err != nil {
		t.Fatal(err)
	}
	if err := c.run(strings.NewReader(""), io.Discard); err == nil {
		t.Fatal("invalid setup published")
	}
	if _, err := os.Stat(invalid); !os.IsNotExist(err) {
		t.Fatal("invalid setup wrote config", err)
	}
}

func TestSetupPersistsFuseCachePolicy(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want bool
	}{
		{"default", nil, false},
		{"direct", []string{"--direct-io"}, true},
		{"cached", []string{"--direct-io=false"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "volume.toml")
			command := &Command{}
			args := append([]string{"--yes", "--config-only", "-c", file}, tc.args...)
			if err := command.Init(args...); err != nil {
				t.Fatal(err)
			}
			if err := command.run(strings.NewReader(""), io.Discard); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var saved struct {
				FUSE struct {
					DirectIO *bool `toml:"direct_io"`
				} `toml:"fuse"`
			}
			if err := toml.Unmarshal(data, &saved); err != nil {
				t.Fatal(err)
			}
			if saved.FUSE.DirectIO == nil || *saved.FUSE.DirectIO != tc.want {
				t.Fatalf("direct_io was not persisted: %s", data)
			}
			mount := mountcmd.New(conf.GatewayOptions{})
			if err := mount.Init("-c", file); err != nil {
				t.Fatal(err)
			}
			opts, err := mount.Profile.FUSEConfig.Options()
			if err != nil || opts.DirectIO != tc.want {
				t.Fatalf("config roundtrip: options=%+v want=%t err=%v", opts, tc.want, err)
			}
		})
	}
}
