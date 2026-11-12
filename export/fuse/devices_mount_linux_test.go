//go:build linux

package fuse

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

func TestMountedDevicePolicy(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for isolated /dev/null node I/O")
	}
	if os.Geteuid() != 0 {
		t.Skip("device-node creation and dev mounts require root")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, policy := range []string{"nodev", "dev"} {
			t.Run(engine+"/"+policy, func(t *testing.T) {
				root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
				mount := filepath.Join(t.TempDir(), "mnt")
				if err := os.Mkdir(mount, 0700); err != nil {
					t.Fatal(err)
				}
				server, err := Mount(root.FS, mount, Options{Mount: gofuse.MountOptions{Options: []string{policy}}})
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := server.Unmount(); err != nil {
						t.Error(err)
					}
					server.Wait()
				}()
				path := filepath.Join(mount, "null")
				if err := unix.Mknod(path, unix.S_IFCHR|0600, int(unix.Mkdev(1, 3))); err != nil {
					t.Fatal(err)
				}
				var st unix.Stat_t
				if err := unix.Stat(path, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFCHR || unix.Major(st.Rdev) != 1 || unix.Minor(st.Rdev) != 3 {
					t.Fatal(st, err)
				}
				file, err := os.OpenFile(path, os.O_RDWR, 0)
				if policy == "nodev" {
					if file != nil {
						file.Close()
					}
					if !errors.Is(err, unix.EACCES) {
						t.Fatalf("nodev open: %v", err)
					}
				} else {
					if err != nil {
						t.Fatal(err)
					}
					payload := []byte("discarded by host null driver")
					if n, err := file.Write(payload); err != nil || n != len(payload) {
						file.Close()
						t.Fatal(n, err)
					}
					var buf [1]byte
					if n, err := file.Read(buf[:]); n != 0 || err != io.EOF {
						file.Close()
						t.Fatal(n, err)
					}
					if err := file.Close(); err != nil {
						t.Fatal(err)
					}
				}
				// This block node is only stat'ed, never opened or initialized.
				block := filepath.Join(mount, "block-stat-only")
				if err := unix.Mknod(block, unix.S_IFBLK|0600, int(unix.Mkdev(7, 123))); err != nil {
					t.Fatal(err)
				}
				if err := unix.Stat(block, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFBLK || unix.Major(st.Rdev) != 7 || unix.Minor(st.Rdev) != 123 {
					t.Fatal(st, err)
				}
				stats := fixtureStorage(root).StatsSnapshot()
				if stats.WriteBytes != 0 || stats.ReadBytes != 0 || stats.BackendPutOperations != 0 {
					t.Fatalf("device traffic entered chunk path: %+v", stats)
				}
			})
		}
	}
}
