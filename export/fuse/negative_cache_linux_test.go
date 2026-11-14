//go:build linux

package fuse

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestNegativeDentryCache(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1")
	}
	for _, exclusive := range []bool{false, true} {
		t.Run(fmt.Sprintf("exclusive=%t", exclusive), func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: meta.EngineNative, CacheBytes: 8 << 20}))
			mountpoint := filepath.Join(t.TempDir(), "mnt")
			if err := os.Mkdir(mountpoint, 0700); err != nil {
				t.Fatal(err)
			}
			server, err := Mount(root.FS, mountpoint, Options{ExclusiveMetadataCache: exclusive})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = server.Unmount(); server.Wait() }()
			path := filepath.Join(mountpoint, "absent")
			const n = 32
			started := time.Now()
			for i := 0; i < n; i++ {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("stat %d: %v", i, err)
				}
			}
			elapsed := time.Since(started)
			stats := fixtureStorage(root).StatsSnapshot().FuseMetadata
			t.Logf("exclusive=%t elapsed=%s metadata=%+v", exclusive, elapsed, stats)
			if exclusive && stats.LookupRequests != 1 {
				t.Fatalf("exclusive negative dentry did not cache: %+v", stats)
			}
			if !exclusive && stats.LookupRequests != n {
				t.Fatalf("strict negative dentry unexpectedly cached: %+v", stats)
			}
			if err := os.WriteFile(path, []byte("created"), 0600); err != nil {
				t.Fatalf("create after cached negative: %v", err)
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("stat after create: %v", err)
			}
		})
	}
}
