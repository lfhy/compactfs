//go:build linux

package fuse

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

func TestMountedSeekEOFAndOpenUnlink(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to check SEEK_DATA/SEEK_HOLE through Linux")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			mountpoint := t.TempDir()
			server, err := Mount(root.FS, mountpoint, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := stopMmapServer(server, mountpoint); err != nil {
					t.Error(err)
				}
			}()
			name := filepath.Join(mountpoint, "file")
			file, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			seek := func(off int64, whence int, want int64, wantErr error) {
				t.Helper()
				got, err := unix.Seek(int(file.Fd()), off, whence)
				if !errors.Is(err, wantErr) || err == nil && got != want {
					t.Fatalf("offset=%d whence=%d: got %d/%v, want %d/%v", off, whence, got, err, want, wantErr)
				}
			}
			for _, whence := range []int{unix.SEEK_DATA, unix.SEEK_HOLE} {
				seek(0, whence, -1, unix.ENXIO)
				seek(1, whence, -1, unix.ENXIO)
			}
			if _, err := file.WriteAt([]byte("end"), 4096); err != nil {
				t.Fatal(err)
			}
			seek(0, unix.SEEK_DATA, 0, nil)
			seek(0, unix.SEEK_HOLE, 4099, nil)
			seek(4098, unix.SEEK_DATA, 4098, nil)
			for _, whence := range []int{unix.SEEK_DATA, unix.SEEK_HOLE} {
				seek(4099, whence, -1, unix.ENXIO)
				seek(4100, whence, -1, unix.ENXIO)
			}
			if err := os.Remove(name); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(name, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if attr, err := file.Stat(); err != nil || attr.Size() != 4099 {
				t.Fatalf("unlinked descriptor attrs: %+v %v", attr, err)
			}
			seek(0, unix.SEEK_HOLE, 4099, nil)
			seek(4096, unix.SEEK_DATA, 4096, nil)
			if err := file.Truncate(0); err != nil {
				t.Fatal(err)
			}
			for _, whence := range []int{unix.SEEK_DATA, unix.SEEK_HOLE} {
				seek(0, whence, -1, unix.ENXIO)
			}
		})
	}
}
