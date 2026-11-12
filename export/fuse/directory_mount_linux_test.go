//go:build linux

package fuse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

// Opt in on a host with /dev/fuse. Normal unit tests need no mount privileges.
func TestMountedDirectoryNoGaps(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise kernel directory cookies")
	}
	for _, mode := range []struct {
		name    string
		options Options
	}{{name: "defaultplus"}, {name: "explicitauto", options: Options{ReadDirPlusAuto: true}}} {
		t.Run(mode.name, func(t *testing.T) {
			for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
				t.Run(kind, func(t *testing.T) {
					testMountedDirectoryNoGaps(t, kind, mode.options)
				})
			}
		})
	}
}

func testMountedDirectoryNoGaps(t *testing.T, kind string, options Options) {
	root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: kind, CacheBytes: 8 << 20}))
	ctx := context.Background()
	const files = 10000
	for i := 0; i < files; i++ {
		if _, err := fixtureStorage(root).Namespace().Create(ctx, 1, fmt.Sprintf("f%09d", i), meta.KindFile, 0644, 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	mountpoint := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mountpoint, 0700); err != nil {
		t.Fatal(err)
	}
	server, err := Mount(root.FS, mountpoint, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			t.Error(err)
		}
		server.Wait()
	}()
	// The first lookup fills the kernel entry/attr cache. Repeated stat of an
	// unchanged inode should not need independent metadata callbacks within TTL.
	path := filepath.Join(mountpoint, "f000000000")
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	before := fixtureStorage(root).StatsSnapshot().FuseMetadata
	started := time.Now()
	for i := 0; i < 100; i++ {
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
	}
	after := fixtureStorage(root).StatsSnapshot().FuseMetadata
	if time.Since(started) < 500*time.Millisecond && (after.LookupRequests != before.LookupRequests || after.GetattrRequests != before.GetattrRequests) {
		t.Fatalf("kernel cache missed inside TTL: before %+v after %+v", before, after)
	}
	// Missing names return ENODATA individually and must not disable xattrs
	// for other inodes or names in this mount.
	before = fixtureStorage(root).StatsSnapshot().FuseMetadata
	for i := 0; i < 50; i++ {
		path := filepath.Join(mountpoint, fmt.Sprintf("f%09d", i))
		if _, err := unix.Getxattr(path, "user.compactfs_test", nil); !errors.Is(err, unix.ENODATA) {
			t.Fatal("getxattr capability", err)
		}
	}
	after = fixtureStorage(root).StatsSnapshot().FuseMetadata
	if after.GetXattrRequests-before.GetXattrRequests != 50 {
		t.Fatal("missing xattr disabled subsequent per-inode requests", before, after)
	}
	for round := 0; round < 6; round++ {
		f, err := os.Open(mountpoint)
		if err != nil {
			t.Fatal(err)
		}
		index := 0
		for {
			items, err := f.ReadDir(256)
			for _, entry := range items {
				want := fmt.Sprintf("f%09d", index)
				if entry.Name() != want {
					_ = f.Close()
					t.Fatalf("round %d: expected %s, got %s", round, want, entry.Name())
				}
				index++
			}
			if err != nil {
				if err != io.EOF {
					t.Fatal(err)
				}
				break
			}
		}
		_ = f.Close()
		if index != files {
			t.Fatalf("round %d: read %d of %d", round, index, files)
		}
		// Warm a non-sequential subset before the next READDIR/PLUS traversal.
		for i := 0; i < files; i += 17 {
			if _, err := os.Stat(filepath.Join(mountpoint, fmt.Sprintf("f%09d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Logf("readdirplus_auto=%t metadata=%+v", options.ReadDirPlusAuto, fixtureStorage(root).StatsSnapshot().FuseMetadata)
}
