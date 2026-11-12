package storage

import (
	"os"
	"path/filepath"
	"slices"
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
	opts, err := c.opts.FUSEConfig.Options()
	if err != nil || opts.UID == nil || *opts.UID != 1234 || opts.GID == nil || *opts.GID != 2345 || opts.Umask != 0o027 || opts.Fmask != 0o111 || opts.Dmask != 2 || !opts.Mount.AllowOther || opts.DisablePermissions {
		t.Fatalf("config: %+v %v", opts, err)
	}
	if err := c.Init("-c", file, "--uid=0", "--gid=-1", "-umask=022", "--fmask=000", "--default-permissions=false", "--allow-other=false"); err != nil {
		t.Fatal(err)
	}
	opts, err = c.opts.FUSEConfig.Options()
	if err != nil || opts.UID == nil || *opts.UID != 0 || opts.GID != nil || opts.Umask != 0o022 || opts.Fmask != 0 || opts.Mount.AllowOther || !opts.DisablePermissions {
		t.Fatalf("CLI overrides: %+v %v", opts, err)
	}
	if err := c.Init("/mnt/test-permissions"); err != nil {
		t.Fatal(err)
	}
	opts, err = c.opts.FUSEConfig.Options()
	if err != nil || opts.UID != nil || opts.GID != nil || opts.Umask != 0 || opts.DisablePermissions || opts.Mount.AllowOther != (os.Geteuid() == 0) {
		t.Fatalf("defaults: %+v %v", opts, err)
	}
	for _, args := range [][]string{{"--uid=-2"}, {"--gid=-2"}, {"--uid=4294967295"}, {"--gid=4294967296"}, {"--umask=888"}, {"--fmask=1000"}, {"--dmask=-1"}, {"--umask="}, {"--umask=+22"}} {
		if err := c.Init(append([]string{"/mnt/test-permissions"}, args...)...); err == nil {
			t.Fatalf("invalid flags accepted: %v", args)
		}
	}
}

func TestFuseDevicePolicyConfig(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	c := &mountCommand{}
	if err := c.Init("/mnt/test-devices"); err != nil {
		t.Fatal(err)
	}
	opts, err := c.opts.FUSEConfig.Options()
	if err != nil || !slices.Contains(opts.Mount.Options, "nodev") || c.opts.FUSEConfig.Settings()["allow_dev"] != false {
		t.Fatal(opts, err)
	}
	file := filepath.Join(t.TempDir(), "volume.toml")
	if err := os.WriteFile(file, []byte("[fuse]\nmountpoint = '/mnt/test-devices'\nallow_dev = true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	opts, err = c.opts.FUSEConfig.Options()
	if err != nil || !slices.Contains(opts.Mount.Options, "dev") || c.opts.FUSEConfig.Settings()["allow_dev"] != true {
		t.Fatal(opts, err)
	}
	if err := c.Init("-c", file, "--allow-dev=false"); err != nil {
		t.Fatal(err)
	}
	opts, err = c.opts.FUSEConfig.Options()
	if err != nil || !slices.Contains(opts.Mount.Options, "nodev") || slices.Contains(opts.Mount.Options, "dev") {
		t.Fatal(opts, err)
	}
}
