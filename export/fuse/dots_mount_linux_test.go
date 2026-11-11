//go:build linux

package fuse

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

// ReadDir/ReadDirent parsers commonly discard dots. Inspect the actual Linux
// dirent64 records so the test cannot pass merely because the consumer filters.
func mountedDotEntries(t *testing.T, fd, bufferSize int) []gofuse.DirEntry {
	t.Helper()
	buffer := make([]byte, bufferSize)
	var entries []gofuse.DirEntry
	for {
		n, err := unix.ReadDirent(fd, buffer)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return entries
		}
		for offset := 0; offset < n; {
			if n-offset < 19 {
				t.Fatalf("short dirent64 header: %d", n-offset)
			}
			record := buffer[offset:n]
			length := int(binary.NativeEndian.Uint16(record[16:18]))
			if length < 20 || length > len(record) {
				t.Fatalf("invalid dirent64 size %d", length)
			}
			end := bytes.IndexByte(record[19:length], 0)
			if end < 0 {
				t.Fatal("unterminated dirent64 name")
			}
			entries = append(entries, gofuse.DirEntry{Ino: binary.NativeEndian.Uint64(record[:8]), Off: binary.NativeEndian.Uint64(record[8:16]), Name: string(record[19 : 19+end])})
			offset += length
		}
	}
}

func TestMountedDirectoryDotsAndRename(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise real getdents64")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}), option.WithDirectoryPageSize(1))
			ctx := context.Background()
			left, err := root.FS.Create(ctx, 1, "left", meta.KindDirectory, 0755, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			right, err := root.FS.Create(ctx, 1, "right", meta.KindDirectory, 0755, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			child, err := root.FS.Create(ctx, left.Inode, "child", meta.KindDirectory, 0755, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{".!", "...", "a"} {
				if _, err := root.FS.Create(ctx, child.Inode, name, meta.KindFile, 0644, 0, 0); err != nil {
					t.Fatal(err)
				}
			}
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
			fd, err := unix.Open(filepath.Join(mount, "left", "child"), unix.O_RDONLY|unix.O_DIRECTORY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer unix.Close(fd)
			want := []string{".", "..", ".!", "...", "a"}
			check := func(offset uint64, size int, parent uint64) {
				t.Helper()
				if _, err := unix.Seek(fd, int64(offset), 0); err != nil {
					t.Fatal(err)
				}
				entries := mountedDotEntries(t, fd, size)
				var names []string
				for i, entry := range entries {
					names = append(names, entry.Name)
					if entry.Off != offset+uint64(i)+1 {
						t.Fatalf("cookie at offset %d: %+v", offset, entry)
					}
					if entry.Name == "." && entry.Ino != child.Inode {
						t.Fatalf("wrong dot inode: %+v", entry)
					}
					if entry.Name == ".." && entry.Ino != parent {
						t.Fatalf("wrong parent inode: %+v want %d", entry, parent)
					}
				}
				if !reflect.DeepEqual(names, want[offset:]) {
					t.Fatalf("offset=%d size=%d: got %v want %v", offset, size, names, want[offset:])
				}
			}
			for _, size := range []int{24, 32, 64, 4096} {
				for _, offset := range []uint64{0, 1, 2} {
					check(offset, size, left.Inode)
				}
			}
			if err := os.Rename(filepath.Join(mount, "left", "child"), filepath.Join(mount, "right", "moved")); err != nil {
				t.Fatal(err)
			}
			for _, offset := range []uint64{1, 0, 2} {
				check(offset, 24, right.Inode)
			}
			// Root's parent must resolve to the root inode itself.
			rootFD, err := unix.Open(mount, unix.O_RDONLY|unix.O_DIRECTORY, 0)
			if err != nil {
				t.Fatal(err)
			}
			entries := mountedDotEntries(t, rootFD, 4096)
			if err := unix.Close(rootFD); err != nil {
				t.Fatal(err)
			}
			if len(entries) < 2 || entries[0].Name != "." || entries[1].Name != ".." || entries[0].Ino != 1 || entries[1].Ino != 1 {
				t.Fatalf("root dots: %+v", entries)
			}
		})
	}
}
