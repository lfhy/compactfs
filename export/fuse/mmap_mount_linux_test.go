//go:build linux

package fuse

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

func TestMountedSharedMmap(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise shared mmap")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) { testMountedSharedMmap(t, engine) })
	}
}

func testMountedSharedMmap(t *testing.T, engine string) {
	t.Helper()
	work := t.TempDir()
	objects := backend.NewMemory()
	open := func() *core.FileSystem {
		t.Helper()
		storage, err := core.New(core.Config{
			Metadata: &meta.Options{Path: filepath.Join(work, "metadata"), Engine: engine, CacheBytes: 8 << 20},
			Chunks:   &chunk.Store{Backend: objects, Codec: codec.Raw{}},
			Read:     &core.ReadConfig{},
		}, option.WithChunkSize(4096), option.WithWorkers(2), option.WithSyncBackend(true))
		if err != nil {
			t.Fatal(err)
		}
		return storage
	}
	storage := open()
	defer func() {
		if storage != nil {
			if err := storage.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	mountpoint := filepath.Join(work, "mnt")
	if err := os.Mkdir(mountpoint, 0o700); err != nil {
		t.Fatal(err)
	}
	server, err := Mount(storage, mountpoint, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if server != nil {
			if err := server.Unmount(); err != nil {
				t.Error(err)
			}
			server.Wait()
		}
	}()
	path := filepath.Join(mountpoint, "file")
	want := bytes.Repeat([]byte("a"), 8192)
	if err := os.WriteFile(path, want, 0o600); err != nil {
		t.Fatal(err)
	}
	// Reopen an existing file, which uses DIRECT_IO instead of Create's flags.
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	mapped, err := unix.Mmap(int(file.Fd()), 0, len(want), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		t.Fatalf("shared mmap of reopened DIRECT_IO file: %v", err)
	}
	defer func() {
		if mapped != nil {
			if err := unix.Munmap(mapped); err != nil {
				t.Error(err)
			}
		}
	}()
	if !bytes.Equal(mapped, want) {
		t.Fatal("initial mapped contents")
	}
	copy(mapped[4093:4102], []byte("mapped-io"))
	copy(want[4093:4102], []byte("mapped-io"))
	if err := unix.Msync(mapped, unix.MS_SYNC); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if n, err := file.ReadAt(got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("mapped writes not visible to direct read: n=%d err=%v equal=%v", n, err, bytes.Equal(got, want))
	}
	// A direct write must invalidate the cached mapping, including partial pages.
	copy(want[31:40], []byte("direct-io"))
	if n, err := file.WriteAt([]byte("direct-io"), 31); err != nil || n != 9 {
		t.Fatalf("write: %d %v", n, err)
	}
	if !bytes.Equal(mapped, want) {
		t.Fatal("direct write left stale bytes in shared mapping")
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := unix.Munmap(mapped); err != nil {
		t.Fatal(err)
	}
	mapped = nil
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := server.Unmount(); err != nil {
		t.Fatal(err)
	}
	server.Wait()
	server = nil
	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}
	storage = nil
	storage = open()
	entry, err := storage.Lookup(t.Context(), 1, "file")
	if err != nil {
		t.Fatal(err)
	}
	handle, err := storage.OpenData(t.Context(), entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close(t.Context())
	if n, err := handle.ReadAt(t.Context(), got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("reopened core lost mmap data: n=%d err=%v equal=%v", n, err, bytes.Equal(got, want))
	}
}
