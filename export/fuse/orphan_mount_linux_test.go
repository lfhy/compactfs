//go:build linux

package fuse

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

func TestMountedOpenUnlinkAndDirectoryReplacement(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise kernel detached-inode FDs")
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
			ctx := context.Background()
			old, err := os.OpenFile(filepath.Join(mount, "file"), os.O_CREATE|os.O_RDWR, 0600)
			if err != nil {
				t.Fatal(err)
			}
			defer old.Close()
			if _, err := old.WriteAt([]byte("before"), 0); err != nil {
				t.Fatal(err)
			}
			info, err := old.Stat()
			if err != nil {
				t.Fatal(err)
			}
			inode := info.Sys().(*syscall.Stat_t).Ino
			if err := os.Remove(filepath.Join(mount, "file")); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(mount, "file")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unlinked pathname: %v", err)
			}
			if _, err := old.WriteAt([]byte("after!"), 0); err != nil {
				t.Fatal(err)
			}
			if err := old.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(mount, "file"), []byte("new"), 0600); err != nil {
				t.Fatal(err)
			}
			if info, err := old.Stat(); err != nil || info.Sys().(*syscall.Stat_t).Nlink != 0 || info.Size() != 6 {
				t.Fatalf("old file fstat: %+v %v", info, err)
			}
			got := make([]byte, 6)
			if _, err := old.ReadAt(got, 0); err != nil || string(got) != "after!" {
				t.Fatalf("old file read: %q %v", got, err)
			}
			if err := old.Close(); err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
				_, err := root.FS.GetAttr(ctx, inode)
				if errors.Is(err, meta.ErrNotFound) {
					break
				}
				time.Sleep(time.Millisecond)
			}
			if _, err := root.FS.GetAttr(ctx, inode); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("released kernel file retained inode: %v", err)
			}
			for _, name := range []string{"source", "target"} {
				if err := os.Mkdir(filepath.Join(mount, name), 0750); err != nil {
					t.Fatal(err)
				}
			}
			target, err := unix.Open(filepath.Join(mount, "target"), unix.O_RDONLY|unix.O_DIRECTORY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer unix.Close(target)
			var before, after unix.Stat_t
			if err := unix.Fstat(target, &before); err != nil {
				t.Fatal(err)
			}
			if err := unix.Rename(filepath.Join(mount, "source"), filepath.Join(mount, "target")); err != nil {
				t.Fatal(err)
			}
			if err := unix.Fstat(target, &after); err != nil || after.Ino != before.Ino || after.Nlink != 0 || after.Mode != before.Mode {
				t.Fatalf("replaced directory fstat: before=%+v after=%+v err=%v", before, after, err)
			}
			if _, err := unix.ReadDirent(target, make([]byte, 4096)); err != nil && !errors.Is(err, unix.ENOENT) {
				t.Fatal(err)
			}
		})
	}
}
