//go:build linux

package fuse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestMountedDirectIORejectsSharedMmap(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to check direct I/O mmap policy")
	}
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote=%v", remote), func(t *testing.T) {
			storage, err := core.New(core.Config{
				Metadata: &meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: meta.EngineBolt},
				Chunks:   &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
				Read:     &core.ReadConfig{},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if storage != nil {
					if err := storage.Close(); err != nil {
						t.Error(err)
					}
				}
			}()
			var access core.Access = storage
			if remote {
				access = remoteAccess{Access: access}
			}
			mountpoint := filepath.Join(t.TempDir(), "mnt")
			if err := os.Mkdir(mountpoint, 0o700); err != nil {
				t.Fatal(err)
			}
			// The remote branch deliberately leaves the option false.
			server, err := Mount(access, mountpoint, Options{DirectIO: !remote})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := stopMmapServer(server, mountpoint); err != nil {
					t.Error(err)
					if errors.Is(err, errMmapServerNotJoined) {
						storage = nil
					}
				}
			}()
			ctx, cancel := context.WithTimeout(t.Context(), mmapFixtureBudget(t, 5*time.Second))
			defer cancel()
			if output, err := runMmapClient(ctx, mountpoint, "direct-reject"); err != nil {
				t.Fatalf("direct mmap policy: %v\n%s", err, output)
			}
		})
	}
}

const writeThroughClientMount = "COMPACTFS_TEST_WRITE_THROUGH_MOUNT"
const writeThroughClientError = "COMPACTFS_TEST_WRITE_THROUGH_ERROR"
const writeThroughOriginal = "accepted-content"

// An ordinary cached write still waits for the daemon's acceptance. Exercise a
// real quota rejection and an immediate storage error, including overwrite and
// growth, then inspect the live FD, a fresh FD and the reopened storage.
func TestMountedWriteThroughFailures(t *testing.T) {
	if mountpoint := os.Getenv(writeThroughClientMount); mountpoint != "" {
		testWriteThroughFailureClient(t, mountpoint, os.Getenv(writeThroughClientError))
		return
	}
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to check write-through failures")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, staged := range []bool{false, true} {
			for _, failure := range []string{"quota", "EIO"} {
				t.Run(fmt.Sprintf("%s/staging=%v/%s", engine, staged, failure), func(t *testing.T) {
					testMountedWriteThroughFailures(t, engine, staged, failure)
				})
			}
		}
	}
}

func testMountedWriteThroughFailures(t *testing.T, engine string, staged bool, failure string) {
	t.Helper()
	work := t.TempDir()
	objects := backend.NewMemory()
	var raw *writer.Store
	open := func() *core.FileSystem {
		t.Helper()
		if staged {
			var err error
			raw, err = writer.Open(filepath.Join(work, "raw"), 8<<20, filepath.Join(work, "metadata"))
			if err != nil {
				t.Fatal(err)
			}
		}
		storage, err := core.New(core.Config{
			Metadata: &meta.Options{Path: filepath.Join(work, "metadata"), Engine: engine, CacheBytes: 8 << 20},
			Chunks:   &chunk.Store{Backend: objects, Codec: codec.Raw{}},
			Read:     &core.ReadConfig{},
		}, option.WithStaging(raw), option.WithChunkSize(4096), option.WithWorkers(2), option.WithQuotaBytes(4096), option.WithSyncBackend(true))
		if err != nil {
			if raw != nil {
				_ = raw.Close()
			}
			t.Fatal(err)
		}
		return storage
	}
	storage := open()
	closeStorage := func() {
		t.Helper()
		if storage != nil {
			if err := storage.Close(); err != nil {
				t.Error(err)
			}
			storage = nil
		}
		if raw != nil {
			if err := raw.Close(); err != nil {
				t.Error(err)
			}
			raw = nil
		}
	}
	defer closeStorage()
	file, err := storage.CreateData(t.Context(), 1, "file", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(t.Context(), []byte(writeThroughOriginal), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Fsync(t.Context()); err != 0 {
		t.Fatal(err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	var access core.Access = storage
	if failure == "EIO" {
		access = rejectCachedWrites{Access: access}
	}
	mountpoint := filepath.Join(work, "mnt")
	if err := os.Mkdir(mountpoint, 0o700); err != nil {
		t.Fatal(err)
	}
	server, err := Mount(access, mountpoint, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if server != nil {
			if err := stopMmapServer(server, mountpoint); err != nil {
				t.Error(err)
				if errors.Is(err, errMmapServerNotJoined) {
					storage, raw = nil, nil
				}
			}
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), mmapFixtureBudget(t, 5*time.Second))
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMountedWriteThroughFailures$", "-test.timeout=0")
	command.Env = append(os.Environ(), writeThroughClientMount+"="+mountpoint, writeThroughClientError+"="+failure)
	command.WaitDelay = time.Second
	command.Cancel = func() error { return errors.Join(forceUnmountMmap(mountpoint), command.Process.Kill()) }
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("cached write error client: %v\n%s", errors.Join(err, ctx.Err(), forceUnmountMmap(mountpoint)), output)
	}
	stopping := server
	server = nil
	if err := stopMmapServer(stopping, mountpoint); err != nil {
		if errors.Is(err, errMmapServerNotJoined) {
			storage, raw = nil, nil
		}
		t.Fatal(err)
	}
	entry, err := storage.Lookup(t.Context(), 1, "file")
	if err != nil || entry.Size != int64(len(writeThroughOriginal)) {
		t.Fatalf("failed write changed core size: %+v %v", entry, err)
	}
	closeStorage()
	storage = open()
	entry, err = storage.Lookup(t.Context(), 1, "file")
	if err != nil || entry.Size != int64(len(writeThroughOriginal)) {
		t.Fatalf("failed write persisted size: %+v %v", entry, err)
	}
	file, err = storage.OpenData(t.Context(), entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(t.Context())
	data := make([]byte, len(writeThroughOriginal))
	if n, err := file.ReadAt(t.Context(), data, 0); err != nil || n != len(data) || string(data) != writeThroughOriginal {
		t.Fatalf("failed write changed persistent bytes: %q n=%d err=%v", data, n, err)
	}
}

func testWriteThroughFailureClient(t *testing.T, mountpoint, failure string) {
	t.Helper()
	path := filepath.Join(mountpoint, "file")
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	data := make([]byte, len(writeThroughOriginal))
	if n, err := file.ReadAt(data, 0); err != nil || n != len(data) || string(data) != writeThroughOriginal {
		t.Fatalf("prime accepted bytes: %q n=%d err=%v", data, n, err)
	}
	expected := syscall.ENOSPC
	offsets := []int64{4096}
	if failure == "EIO" {
		expected = syscall.EIO
		offsets = []int64{0, 4096}
	}
	for _, offset := range offsets {
		if n, err := file.WriteAt([]byte("rejected"), offset); n != 0 || !errors.Is(err, expected) {
			t.Fatalf("failed write ACK: off=%d n=%d err=%v, want zero/%v", offset, n, err, expected)
		}
		info, err := file.Stat()
		if err != nil || info.Size() != int64(len(writeThroughOriginal)) {
			t.Fatalf("failed write changed FD size: %v %v", info, err)
		}
		if n, err := file.ReadAt(data, 0); err != nil || n != len(data) || !bytes.Equal(data, []byte(writeThroughOriginal)) {
			t.Fatalf("failed write polluted cached bytes: %q n=%d err=%v", data, n, err)
		}
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != writeThroughOriginal {
		t.Fatalf("failed write changed fresh FD: %q %v", got, err)
	}
}

type rejectCachedWrites struct{ core.Access }

func (a rejectCachedWrites) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	file, err := a.Access.OpenData(ctx, inode)
	if err != nil {
		return nil, err
	}
	return rejectCachedWriteFile{DataFile: file}, nil
}

type rejectCachedWriteFile struct{ core.DataFile }

func (rejectCachedWriteFile) WriteAt(context.Context, []byte, int64) (int, error) {
	return 0, syscall.EIO
}
