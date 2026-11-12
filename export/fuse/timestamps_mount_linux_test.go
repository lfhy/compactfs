//go:build linux

package fuse

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

func TestMountedTimestamps(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise real utimensat/link/rename")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			mount := filepath.Join(t.TempDir(), "mnt")
			if err := os.Mkdir(mount, 0700); err != nil {
				t.Fatal(err)
			}
			server, err := Mount(root.FS, mount, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := server.Unmount(); err != nil {
					t.Error(err)
				}
				server.Wait()
			}()
			stat := func(path string) unix.Stat_t {
				t.Helper()
				var value unix.Stat_t
				if err := unix.Stat(path, &value); err != nil {
					t.Fatal(err)
				}
				return value
			}
			path := filepath.Join(mount, "file")
			if err := os.WriteFile(path, []byte("payload"), 0600); err != nil {
				t.Fatal(err)
			}
			before := stat(path)
			// generic/221: updating only atime must update ctime, preserve mtime.
			atime := unix.Timespec{Sec: 1000000000, Nsec: 123456789}
			if err := unix.UtimesNanoAt(unix.AT_FDCWD, path, []unix.Timespec{atime, {Nsec: unix.UTIME_OMIT}}, 0); err != nil {
				t.Fatal(err)
			}
			after := stat(path)
			if after.Atim != atime || after.Mtim != before.Mtim || !time.Unix(after.Ctim.Sec, after.Ctim.Nsec).After(time.Unix(before.Ctim.Sec, before.Ctim.Nsec)) {
				t.Fatalf("atime-only utimensat: before %+v, after %+v", before, after)
			}
			// generic/236: both names must expose the updated shared ctime.
			alias := filepath.Join(mount, "alias")
			if err := os.Link(path, alias); err != nil {
				t.Fatal(err)
			}
			linked := stat(path)
			other := stat(alias)
			if linked.Ino != other.Ino || linked.Nlink != 2 || linked.Ctim != other.Ctim || linked.Ctim == after.Ctim || linked.Mtim != after.Mtim {
				t.Fatalf("shared link timestamps: source %+v, alias %+v", linked, other)
			}
			if _, err := os.ReadFile(alias); err != nil {
				t.Fatal(err)
			}
			read := stat(path)
			if read.Atim != linked.Atim || read.Mtim != linked.Mtim || read.Ctim != linked.Ctim {
				t.Fatalf("noatime read changed times: before %+v, after %+v", linked, read)
			}
			// generic/309: replace an existing destination and update both parent times.
			dir := filepath.Join(mount, "dir")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(dir, "target")
			if err := os.WriteFile(target, nil, 0600); err != nil {
				t.Fatal(err)
			}
			parent := stat(dir)
			if err := os.Rename(alias, target); err != nil {
				t.Fatal(err)
			}
			changed := stat(dir)
			if changed.Mtim == parent.Mtim || changed.Ctim == parent.Ctim {
				t.Fatalf("rename replacement did not update parent times: before %+v, after %+v", parent, changed)
			}
		})
	}
}
