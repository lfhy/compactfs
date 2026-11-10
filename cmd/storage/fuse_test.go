package storage

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestFusePermissionConfigAndCLIOverrides(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	file := filepath.Join(t.TempDir(), "volume.toml")
	if err := os.WriteFile(file, []byte(`[fuse]
mountpoint = '/mnt/test-permissions'
uid = 1234
gid = 2345
umask = '027'
fmask = '111'
dmask = '002'
allow_other = true
default_permissions = true
`), 0600); err != nil {
		t.Fatal(err)
	}
	c := &mountCommand{}
	if err := c.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	opts, err := c.opts.fuseConfig.options()
	if err != nil || opts.UID == nil || *opts.UID != 1234 || opts.GID == nil || *opts.GID != 2345 || opts.Umask != 0o027 || opts.Fmask != 0o111 || opts.Dmask != 2 || !opts.Mount.AllowOther || opts.DisablePermissions {
		t.Fatalf("config: %+v %v", opts, err)
	}
	if err := c.Init("-c", file, "--uid=0", "--gid=-1", "-umask=022", "--fmask=000", "--default-permissions=false", "--allow-other=false"); err != nil {
		t.Fatal(err)
	}
	opts, err = c.opts.fuseConfig.options()
	if err != nil || opts.UID == nil || *opts.UID != 0 || opts.GID != nil || opts.Umask != 0o022 || opts.Fmask != 0 || opts.Mount.AllowOther || !opts.DisablePermissions {
		t.Fatalf("CLI overrides: %+v %v", opts, err)
	}
	if err := c.Init("/mnt/test-permissions"); err != nil {
		t.Fatal(err)
	}
	opts, err = c.opts.fuseConfig.options()
	if err != nil || opts.UID != nil || opts.GID != nil || opts.Umask != 0 || opts.DisablePermissions || opts.Mount.AllowOther != (os.Geteuid() == 0) {
		t.Fatalf("defaults: %+v %v", opts, err)
	}
	for _, args := range [][]string{{"--uid=-2"}, {"--gid=-2"}, {"--uid=4294967295"}, {"--gid=4294967296"}, {"--umask=888"}, {"--fmask=1000"}, {"--dmask=-1"}, {"--umask="}, {"--umask=+22"}} {
		if err := c.Init(append([]string{"/mnt/test-permissions"}, args...)...); err == nil {
			t.Fatalf("invalid flags accepted: %v", args)
		}
	}
}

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
			setup := &setupCommand{}
			if err := setup.Init(append([]string{"--yes", "--config-only", "-c", file}, tc.args...)...); err != nil {
				t.Fatal(err)
			}
			if err := setup.run(strings.NewReader(""), io.Discard); err != nil {
				t.Fatal(err)
			}
			mount := &mountCommand{}
			if err := mount.Init("-c", file); err != nil {
				t.Fatal(err)
			}
			if mount.opts.allowOther != tc.want || !mount.opts.defaultPermissions {
				t.Fatalf("saved config: allow_other=%t want=%t default_permissions=%t", mount.opts.allowOther, tc.want, mount.opts.defaultPermissions)
			}
			if err := mount.Init("-c", file, "--allow-other="+strconv.FormatBool(!tc.want)); err != nil {
				t.Fatal(err)
			}
			if mount.opts.allowOther == tc.want {
				t.Fatal("explicit CLI did not override saved config")
			}
		})
	}
}

func TestSetupPersistsFusePermissions(t *testing.T) {
	file := filepath.Join(t.TempDir(), "volume.toml")
	c := &setupCommand{}
	if err := c.Init("--yes", "--config-only", "-c", file, "--uid=1001", "--gid=1002", "--umask=077", "--fmask=111", "--dmask=000", "--allow-other"); err != nil {
		t.Fatal(err)
	}
	if err := c.run(strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	opts, err := mount.opts.fuseConfig.options()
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
