//go:build linux

package fuse

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

func TestMountedUnsupportedXattrs(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to check kernel xattr capability errors")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			entries := make([]meta.Entry, 3)
			for i, name := range []string{"first", "second", "third"} {
				entry, err := fixtureStorage(root).Namespace().Create(context.Background(), 1, name, meta.KindFile, 0644, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				entries[i] = entry
			}
			mountpoint := t.TempDir()
			server, err := Mount(root.FS, mountpoint, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := server.Unmount(); err != nil {
					t.Error(err)
				}
				server.Wait()
			}()
			for _, entry := range entries {
				path := filepath.Join(mountpoint, entry.Name)
				for _, flags := range []int{0, unix.XATTR_CREATE, unix.XATTR_REPLACE} {
					if err := unix.Setxattr(path, "user.compactfs_test", []byte("value"), flags); !errors.Is(err, unix.EOPNOTSUPP) {
						t.Fatalf("setxattr %s flags=%d: got %v, want EOPNOTSUPP", entry.Name, flags, err)
					}
				}
				if err := unix.Removexattr(path, "user.compactfs_test"); !errors.Is(err, unix.EOPNOTSUPP) {
					t.Fatalf("removexattr %s: got %v, want EOPNOTSUPP", entry.Name, err)
				}
				if _, err := unix.Getxattr(path, "user.compactfs_test", nil); !errors.Is(err, unix.EOPNOTSUPP) {
					t.Fatalf("getxattr %s: got %v, want EOPNOTSUPP", entry.Name, err)
				}
				after, err := fixtureStorage(root).Namespace().Get(entry.Inode)
				if err != nil || !reflect.DeepEqual(entry, after) {
					t.Fatalf("unsupported xattr changed metadata: before=%+v after=%+v err=%v", entry, after, err)
				}
			}
		})
	}
}
