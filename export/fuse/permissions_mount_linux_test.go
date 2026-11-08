//go:build linux

package fuse

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// Real credentials exercise kernel DAC, supplementary groups, sticky and
// setgid, rather than treating a successful chmod callback as access control.
func TestMountedPermissions(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" || os.Geteuid() != 0 {
		t.Skip("set COMPACTFS_TEST_FUSE=1 as root to test distinct kernel credentials")
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20}))
			ctx := context.Background()
			if _, err := fixtureStorage(root).Namespace().Modify(ctx, 1, func(e *meta.Entry) error { e.Mode = 0o777; return nil }); err != nil {
				t.Fatal(err)
			}
			for _, e := range []meta.Entry{
				{Name: "private", Kind: meta.KindFile, Mode: 0o600, UID: 12001, GID: 12002},
				{Name: "group", Kind: meta.KindFile, Mode: 0o640, UID: 12001, GID: 12003},
				{Name: "locked", Kind: meta.KindDirectory, Mode: 0o700, UID: 12001, GID: 12002},
				{Name: "shared", Kind: meta.KindDirectory, Mode: 0o1777},
				{Name: "team", Kind: meta.KindDirectory, Mode: 0o2777, GID: 12003},
			} {
				if _, err := fixtureStorage(root).Namespace().Create(ctx, 1, e.Name, e.Kind, e.Mode, e.UID, e.GID); err != nil {
					t.Fatal(err)
				}
			}
			// A direct child of /tmp is traversable by the test identities;
			// metadata and chunks remain in their own private test directories.
			mountpoint, err := os.MkdirTemp("", "cpfs-permissions-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(mountpoint)
			if err := os.Chmod(mountpoint, 0755); err != nil {
				t.Fatal(err)
			}
			server, err := Mount(root.FS, mountpoint, Options{Mount: gofuse.MountOptions{AllowOther: true}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = server.Unmount(); server.Wait() }()
			run := func(uid, gid uint32, groups []uint32, script string) {
				t.Helper()
				cmd := exec.Command("/bin/sh", "-c", "set -eu\np=$1\n"+script, "permissions", mountpoint)
				cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: gid, Groups: groups}}
				if output, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("uid=%d gid=%d groups=%v: %v\n%s", uid, gid, groups, err, output)
				}
			}
			run(12001, 12002, nil, `
umask 027
printf 'owned' > "$p/created"
mkdir "$p/created-dir"
printf 'sticky' > "$p/shared/owned"
mkdir "$p/team/subdir"
printf 'group' > "$p/team/subdir/file"
chmod 000 "$p/created"
if cat "$p/created" >/dev/null 2>&1; then exit 21; fi
chmod 640 "$p/created"
if chown 12004 "$p/created" 2>/dev/null; then exit 22; fi
`)
			for _, want := range []struct {
				name           string
				uid, gid, mode uint32
			}{
				{"created", 12001, 12002, 0o640}, {"created-dir", 12001, 12002, 0o750},
				{"team/subdir", 12001, 12003, 0o2750}, {"team/subdir/file", 12001, 12003, 0o640},
			} {
				var st syscall.Stat_t
				if err := syscall.Stat(filepath.Join(mountpoint, want.name), &st); err != nil || st.Uid != want.uid || st.Gid != want.gid || st.Mode&0o7777 != want.mode {
					t.Fatalf("stat %s: uid=%d gid=%d mode=%o err=%v", want.name, st.Uid, st.Gid, st.Mode&0o7777, err)
				}
			}
			run(12004, 12005, []uint32{12003}, `
cat "$p/group" >/dev/null
if cat "$p/private" >/dev/null 2>&1; then exit 31; fi
if printf 'bad' > "$p/group" 2>/dev/null; then exit 32; fi
if touch "$p/locked/bad" 2>/dev/null; then exit 33; fi
if chmod 777 "$p/private" 2>/dev/null; then exit 34; fi
if rm "$p/shared/owned" 2>/dev/null; then exit 35; fi
if mv "$p/shared/owned" "$p/stolen" 2>/dev/null; then exit 36; fi
`)
		})
	}
}
