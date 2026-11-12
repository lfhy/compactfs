//go:build linux

package fuse

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

func TestMountedRenameat2NoReplaceAndExchange(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise kernel renameat2")
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(kind, func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20}))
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
			rename := func(old, new string, flags uint) error {
				return unix.Renameat2(unix.AT_FDCWD, filepath.Join(mount, old), unix.AT_FDCWD, filepath.Join(mount, new), flags)
			}
			inode := func(name string) uint64 {
				t.Helper()
				info, err := os.Lstat(filepath.Join(mount, name))
				if err != nil {
					t.Fatal(err)
				}
				return info.Sys().(*syscall.Stat_t).Ino
			}
			for name, data := range map[string]string{"left": "left data", "right": "right data"} {
				if err := os.WriteFile(filepath.Join(mount, name), []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			leftID, rightID := inode("left"), inode("right")
			old, err := os.OpenFile(filepath.Join(mount, "left"), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer old.Close()
			if err := os.Link(filepath.Join(mount, "left"), filepath.Join(mount, "alias")); err != nil {
				t.Fatal(err)
			}
			for _, pair := range [][2]string{{"left", "left"}, {"left", "right"}, {"left", "alias"}} {
				if err := rename(pair[0], pair[1], unix.RENAME_NOREPLACE); !errors.Is(err, unix.EEXIST) {
					t.Fatalf("no replace %v: %v", pair, err)
				}
			}
			if err := rename("left", "alias", unix.RENAME_EXCHANGE); err != nil {
				t.Fatal(err)
			}
			if err := rename("left", "right", unix.RENAME_EXCHANGE); err != nil {
				t.Fatal(err)
			}
			if inode("left") != rightID || inode("right") != leftID || inode("alias") != leftID {
				t.Fatal("kernel names did not follow atomic exchange")
			}
			if _, err := old.WriteAt([]byte("FD"), 0); err != nil {
				t.Fatal(err)
			}
			if err := old.Sync(); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(filepath.Join(mount, "right")); err != nil || string(got) != "FDft data" {
				t.Fatalf("open FD no longer writes its exchanged inode: %q %v", got, err)
			}
			if got, err := os.ReadFile(filepath.Join(mount, "left")); err != nil || string(got) != "right data" {
				t.Fatalf("exchange replaced target data: %q %v", got, err)
			}
			if err := rename("left", "new", unix.RENAME_NOREPLACE); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(mount, "left")); !errors.Is(err, os.ErrNotExist) || inode("new") != rightID {
				t.Fatalf("no replace did not move missing target: %v", err)
			}
			if err := os.MkdirAll(filepath.Join(mount, "tree", "sub"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(mount, "tree", "sub", "child"), []byte("subtree"), 0600); err != nil {
				t.Fatal(err)
			}
			dirID := inode("tree")
			if err := rename("tree", "right", unix.RENAME_EXCHANGE); err != nil {
				t.Fatalf("nonempty directory/file exchange: %v", err)
			}
			if inode("right") != dirID || inode("tree") != leftID {
				t.Fatal("mixed type exchange lost inode identity")
			}
			if got, err := os.ReadFile(filepath.Join(mount, "right", "sub", "child")); err != nil || string(got) != "subtree" {
				t.Fatalf("mixed type exchange lost subtree: %q %v", got, err)
			}
			for _, pair := range [][2]string{{"right", "right/sub"}, {"right/sub", "right"}, {"right", "right/sub/child"}, {"right/sub/child", "right"}} {
				if err := rename(pair[0], pair[1], unix.RENAME_EXCHANGE); !errors.Is(err, unix.EINVAL) {
					t.Fatalf("directory cycle %v: %v", pair, err)
				}
			}
			if err := rename("right", "missing", unix.RENAME_EXCHANGE); !errors.Is(err, unix.ENOENT) {
				t.Fatalf("missing exchange target: %v", err)
			}
		})
	}
}
