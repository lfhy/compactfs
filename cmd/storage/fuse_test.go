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

func TestFuseMaxWriteDefaultsToNegotiatedRemoteBound(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	c := &mountCommand{}
	if err := c.Init("/mnt/test-max-write"); err != nil {
		t.Fatal(err)
	}
	opts, err := c.opts.FUSEConfig.Options()
	if err != nil {
		t.Fatal(err)
	}
	if opts.Mount.MaxWrite != 0 || c.opts.FUSEConfig.Settings()["max_write"] != 0 {
		t.Fatalf("default max-write=%d settings=%v, want auto zero", opts.Mount.MaxWrite, c.opts.FUSEConfig.Settings())
	}
	if err := c.Init("/mnt/test-max-write", "--max-write=65536"); err != nil {
		t.Fatal(err)
	}
	opts, err = c.opts.FUSEConfig.Options()
	if err != nil || opts.Mount.MaxWrite != 65536 {
		t.Fatalf("explicit max-write=%d err=%v, want 65536", opts.Mount.MaxWrite, err)
	}
}

func TestFuseKernelTransportConfig(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	file := filepath.Join(t.TempDir(), "volume.toml")
	if err := os.WriteFile(file, []byte("[fuse]\nmountpoint='/mnt/cpfs-kernel'\nkernel='cpfs'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	c := &mountCommand{}
	if err := c.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	opts, err := c.opts.FUSEConfig.Options()
	if err != nil {
		t.Fatal(err)
	}
	if opts.Mount.DevicePath != "/dev/cpfs" || opts.Mount.FilesystemType != "cpfs" || !opts.Mount.DirectMountStrict || !opts.Mount.DirectMount {
		t.Fatalf("cpfs transport: %+v", opts.Mount)
	}
	if got := c.opts.FUSEConfig.Settings()["kernel"]; got != "cpfs" {
		t.Fatalf("cpfs setting=%v", got)
	}
	if err := c.Init("/mnt/cpfs-kernel", "--fuse-kernel=fuse"); err != nil {
		t.Fatal(err)
	}
	opts, err = c.opts.FUSEConfig.Options()
	if err != nil || opts.Mount.DevicePath != "" || opts.Mount.FilesystemType != "" || opts.Mount.DirectMount || opts.Mount.DirectMountStrict {
		t.Fatalf("standard transport: %+v err=%v", opts.Mount, err)
	}
	for _, value := range []string{"", "FUSE", "CPFS"} {
		c := &mountCommand{}
		args := []string{"/mnt/cpfs-kernel"}
		if value != "" {
			args = append(args, "--fuse-kernel="+value)
		}
		if err := c.Init(args...); err != nil {
			t.Fatal(err)
		}
		if _, err := c.opts.FUSEConfig.Options(); err != nil {
			t.Fatalf("kernel=%q: %v", value, err)
		}
	}
	c = &mountCommand{}
	if err := c.Init("/mnt/cpfs-kernel", "--fuse-kernel=unknown"); err == nil {
		t.Fatal("unknown FUSE kernel accepted")
	}
}

func TestFuseDirectIOConfigAndOverrides(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	file := filepath.Join(t.TempDir(), "volume.toml")
	if err := os.WriteFile(file, []byte("[fuse]\nmountpoint = '/mnt/test-cache-policy'\ndirect_io = true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		want bool
	}{
		{"default", []string{"/mnt/test-cache-policy"}, false},
		{"cli-enabled", []string{"/mnt/test-cache-policy", "--direct-io"}, true},
		{"toml-enabled", []string{"-c", file}, true},
		{"cli-overrides-toml", []string{"-c", file, "--direct-io=false"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			command := &mountCommand{}
			if err := command.Init(tc.args...); err != nil {
				t.Fatal(err)
			}
			opts, err := command.opts.FUSEConfig.Options()
			if err != nil || opts.DirectIO != tc.want || command.opts.FUSEConfig.Settings()["direct_io"] != tc.want {
				t.Fatalf("direct_io: options=%+v settings=%v want=%t err=%v", opts, command.opts.FUSEConfig.Settings(), tc.want, err)
			}
		})
	}
	for _, args := range [][]string{{"--direct-io=invalid"}, {"--direct-io-unknown=true"}} {
		command := &mountCommand{}
		if err := command.Init(append([]string{"/mnt/test-cache-policy"}, args...)...); err == nil {
			t.Fatalf("invalid flags accepted: %v", args)
		}
	}
	if err := os.WriteFile(file, []byte("[fuse]\nmountpoint = '/mnt/test-cache-policy'\ndirect_io = false\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command := &mountCommand{}
	if err := command.Init("-c", file, "--direct-io=true"); err != nil {
		t.Fatal(err)
	}
	opts, err := command.opts.FUSEConfig.Options()
	if err != nil || !opts.DirectIO {
		t.Fatalf("CLI true override: %+v %v", opts, err)
	}
}

func TestFuseDirectoryReadPolicyConfig(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	path := filepath.Join(t.TempDir(), "volume.toml")
	if err := os.WriteFile(path, []byte("[fuse]\nmountpoint='/mnt/directory-policy'\nreaddirplus_auto=true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"/mnt/directory-policy"}, false},
		{[]string{"/mnt/directory-policy", "--readdirplus-auto"}, true},
		{[]string{"-c", path}, true},
		{[]string{"-c", path, "--readdirplus-auto=false"}, false},
	} {
		c := &mountCommand{}
		if err := c.Init(tc.args...); err != nil {
			t.Fatal(err)
		}
		opts, err := c.opts.FUSEConfig.Options()
		if err != nil || opts.ReadDirPlusAuto != tc.want || c.opts.FUSEConfig.Settings()["readdirplus_auto"] != tc.want {
			t.Fatalf("args=%v options=%+v settings=%v err=%v", tc.args, opts, c.opts.FUSEConfig.Settings(), err)
		}
	}
}

func TestFuseKernelMetadataCacheConfig(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	file := filepath.Join(t.TempDir(), "volume.toml")
	if err := os.WriteFile(file, []byte("[fuse]\nmountpoint='/mnt/metadata-cache'\nkernel_metadata_cache=false\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"/mnt/metadata-cache"}, true},
		{[]string{"/mnt/metadata-cache", "--kernel-metadata-cache=false"}, false},
		{[]string{"-c", file}, false},
		{[]string{"-c", file, "--kernel-metadata-cache=true"}, true},
	} {
		c := &mountCommand{}
		if err := c.Init(tc.args...); err != nil {
			t.Fatal(err)
		}
		if c.opts.KernelMetadataCache != tc.want || c.opts.FUSEConfig.Settings()["kernel_metadata_cache"] != tc.want {
			t.Fatalf("args=%v enabled=%t settings=%v", tc.args, c.opts.KernelMetadataCache, c.opts.FUSEConfig.Settings())
		}
		// Parsing configuration cannot establish exclusive ownership. Only the
		// command, after opening the real storage, may make this assertion.
		options, err := c.opts.FUSEConfig.Options()
		if err != nil || options.ExclusiveMetadataCache {
			t.Fatalf("configuration asserted exclusive ownership: %+v %v", options, err)
		}
	}
	c := &mountCommand{}
	if err := c.Init("/mnt/metadata-cache", "--kernel-metadata-cache=invalid"); err == nil {
		t.Fatal("invalid metadata cache setting accepted")
	}
}
