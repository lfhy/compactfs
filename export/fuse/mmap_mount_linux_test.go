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
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

const mmapClientMount = "COMPACTFS_TEST_MMAP_CLIENT_MOUNT"
const mmapClientMode = "COMPACTFS_TEST_MMAP_CLIENT_MODE"

var errMmapServerNotJoined = errors.New("mmap server failed to stop after forced unmount")

func TestMountedSharedMmap(t *testing.T) {
	if mountpoint := os.Getenv(mmapClientMount); mountpoint != "" {
		testMmapClient(t, mountpoint, os.Getenv(mmapClientMode))
		return
	}
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise shared mmap")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, staged := range []bool{false, true} {
			for _, mode := range []string{"coherence", "private-source"} {
				t.Run(fmt.Sprintf("%s/staging=%v/%s", engine, staged, mode), func(t *testing.T) {
					testMountedSharedMmap(t, engine, staged, mode)
				})
			}
		}
	}
}

func testMountedSharedMmap(t *testing.T, engine string, staged bool, mode string) {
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
		}, option.WithStaging(raw), option.WithChunkSize(4096), option.WithWorkers(2), option.WithSyncBackend(true))
		if err != nil {
			if raw != nil {
				_ = raw.Close()
			}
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
		if raw != nil {
			if err := raw.Close(); err != nil {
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
			if err := stopMmapServer(server, mountpoint); err != nil {
				t.Error(err)
				if errors.Is(err, errMmapServerNotJoined) {
					// Never close storage beneath a server that has not joined.
					storage, raw = nil, nil
				}
			}
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), mmapFixtureBudget(t, 5*time.Second))
	defer cancel()
	if output, err := runMmapClient(ctx, mountpoint, mode); err != nil {
		t.Fatalf("mmap client: %v\n%s", err, output)
	}
	stopping := server
	server = nil
	if err := stopMmapServer(stopping, mountpoint); err != nil {
		if errors.Is(err, errMmapServerNotJoined) {
			storage, raw = nil, nil
		}
		t.Fatal(err)
	}
	if err := storage.Close(); err != nil {
		t.Fatal(err)
	}
	storage = nil
	if raw != nil {
		if err := raw.Close(); err != nil {
			t.Fatal(err)
		}
		raw = nil
	}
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
	want := mmapExpectedContents(true)
	if mode == "private-source" {
		want = bytes.Repeat([]byte("b"), 8192)
	}
	got := make([]byte, len(want))
	if n, err := handle.ReadAt(t.Context(), got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("reopened core lost mmap data: n=%d err=%v equal=%v", n, err, bytes.Equal(got, want))
	}
}

// mmapExpectedContents is independent of the child result: reopen verifies the
// complete expected bytes, rather than trusting data reported by the client.
func mmapExpectedContents(edited bool) []byte {
	want := bytes.Repeat([]byte("a"), 8192)
	if edited {
		copy(want[4093:4102], "mapped-io")
		copy(want[31:40], "direct-io")
		copy(want[17:26], "dirty-map")
		copy(want[80:89], "pwrite-io")
	}
	return want
}

func testMmapClient(t *testing.T, mountpoint, mode string) {
	t.Helper()
	path := filepath.Join(mountpoint, "file")
	want := mmapExpectedContents(false)
	if mode == "private-source" {
		copy(want[4096:], bytes.Repeat([]byte("b"), 4096))
	}
	if mode != "fault" {
		if err := os.WriteFile(path, want, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Create and later Open share the mount policy. The child owns mapped
	// pages, independently of the runtime serving its FUSE requests.
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	mapFlags := unix.MAP_SHARED
	if mode == "private-source" {
		mapFlags = unix.MAP_PRIVATE
	}
	mapped, err := unix.Mmap(int(file.Fd()), 0, len(want), unix.PROT_READ|unix.PROT_WRITE, mapFlags)
	if mode == "direct-reject" {
		if !errors.Is(err, syscall.ENODEV) {
			if err == nil {
				_ = unix.Munmap(mapped)
			}
			t.Fatalf("direct shared mmap: %v, want ENODEV", err)
		}
		return
	}
	if err != nil {
		t.Fatalf("mmap of reopened file: %v", err)
	}
	defer func() {
		if mapped != nil {
			if err := unix.Munmap(mapped); err != nil {
				t.Error(err)
			}
		}
	}()
	if mode == "fault" {
		// A real fault is held in the parent's FUSE READ until cancellation.
		if mapped[0] != 'a' {
			t.Fatal("unexpected fault-test contents")
		}
		t.Fatal("gated mmap fault unexpectedly completed")
	}
	if mode == "private-source" {
		// Fault the pwrite source from a different page of the same inode.
		// Page0 has no private COW modification and must observe pagecache
		// changes from the accepted write (the official mmap-rw-fault boundary).
		if n, err := file.WriteAt(mapped[4096:8192], 0); err != nil || n != 4096 {
			t.Fatalf("private mapping source pwrite: %d %v", n, err)
		}
		want = bytes.Repeat([]byte("b"), 8192)
		if !bytes.Equal(mapped, want) {
			t.Fatal("accepted pwrite left stale bytes in private mapping")
		}
		if err := file.Sync(); err != nil {
			t.Fatal(err)
		}
		return
	}
	if !bytes.Equal(mapped, want) {
		t.Fatal("initial mapped contents")
	}
	// Two modifications in one page: a dirty MAP_SHARED byte range must
	// survive an ordinary pwrite at a different offset, before msync/fsync.
	copy(mapped[17:26], "dirty-map")
	copy(want[17:26], "dirty-map")
	if n, err := file.WriteAt([]byte("pwrite-io"), 80); err != nil || n != 9 {
		t.Fatalf("mixed same-page pwrite: %d %v", n, err)
	}
	copy(want[80:89], "pwrite-io")
	if !bytes.Equal(mapped, want) {
		t.Fatal("mixed same-page writes lost a mapped or pwrite modification")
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
		t.Fatalf("mapped writes not visible to ordinary read: n=%d err=%v equal=%v", n, err, bytes.Equal(got, want))
	}
	// An ordinary write must update the same cached mapping, including partial pages.
	copy(want[31:40], []byte("direct-io"))
	if n, err := file.WriteAt([]byte("direct-io"), 31); err != nil || n != 9 {
		t.Fatalf("write: %d %v", n, err)
	}
	if !bytes.Equal(mapped, want) {
		t.Fatal("ordinary write left stale bytes in shared mapping")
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

}

// The client has its own runtime. A page fault while comparing mapped memory
// must not consume a P or join a GC stop-the-world of the serving runtime.
// See go-fuse issue #261 and fuse/test/cachecontrol_test.go's assertMmapRead.
func runMmapClient(ctx context.Context, mountpoint, mode string) ([]byte, error) {
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMountedSharedMmap$", "-test.timeout=0")
	command.Env = append(os.Environ(), mmapClientMount+"="+mountpoint, mmapClientMode+"="+mode, "GOMAXPROCS=1")
	command.WaitDelay = time.Second
	command.Cancel = func() error {
		// Kill alone cannot release a task blocked in an mmap fault. Abort our
		// own FUSE connection first, then kill/reap the child process.
		err := forceUnmountMmap(mountpoint)
		return errors.Join(err, command.Process.Kill())
	}
	output, err := command.CombinedOutput()
	if err != nil {
		err = errors.Join(err, ctx.Err(), forceUnmountMmap(mountpoint))
	}
	return output, err
}

func mmapFixtureBudget(t *testing.T, maximum time.Duration) time.Duration {
	t.Helper()
	if deadline, ok := t.Deadline(); ok {
		if remaining := time.Until(deadline) - 3*time.Second; remaining < maximum {
			if remaining <= 0 {
				t.Fatal("insufficient time left for bounded mmap fixture cleanup")
			}
			return remaining
		}
	}
	return maximum
}

func forceUnmountMmap(mountpoint string) error {
	err := unix.Unmount(mountpoint, unix.MNT_FORCE|unix.MNT_DETACH)
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
		return nil // Already detached by a previous cancellation/cleanup.
	}
	return err
}

func mmapFixtureMounted(mountpoint string) bool {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return true // Preserve an unmount error if mount state cannot be checked.
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 4 && fields[4] == mountpoint {
			return true
		}
	}
	return false
}

func stopMmapServer(server *gofuse.Server, mountpoint string) error {
	unmounted := make(chan error, 1)
	go func() { unmounted <- server.Unmount() }()
	var unmountErr error
	select {
	case unmountErr = <-unmounted:
		if unmountErr != nil && !mmapFixtureMounted(mountpoint) {
			unmountErr = nil // Client cancellation already aborted this mount.
		}
	case <-time.After(time.Second):
		unmountErr = errors.New("mmap server graceful unmount timed out")
	}
	if unmountErr != nil {
		unmountErr = errors.Join(unmountErr, forceUnmountMmap(mountpoint))
	}
	joined := make(chan struct{})
	go func() { server.Wait(); close(joined) }()
	select {
	case <-joined:
		return unmountErr
	case <-time.After(time.Second):
		return errors.Join(unmountErr, errMmapServerNotJoined)
	}
}

// A blocked real mmap page fault checks that the parent's deadline remains
// responsive and aborts only this test's mount before reaping its child.
func TestMountedMmapFaultCancellation(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise mmap fault cancellation")
	}
	if os.Geteuid() != 0 {
		t.Skip("forced FUSE unmount requires root")
	}
	root, _ := metadataFixture(t)
	file, err := root.FS.CreateData(t.Context(), 1, "file", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(t.Context(), mmapExpectedContents(false), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	gate := &mmapFaultAccess{Access: root.FS, entered: make(chan struct{}), canceled: make(chan struct{})}
	mountpoint := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mountpoint, 0700); err != nil {
		t.Fatal(err)
	}
	server, err := Mount(gate, mountpoint, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := stopMmapServer(server, mountpoint); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), mmapFixtureBudget(t, 5*time.Second))
	defer cancel()
	go func() {
		select {
		case <-gate.entered:
			cancel()
		case <-ctx.Done():
		}
	}()
	output, err := runMmapClient(ctx, mountpoint, "fault")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("fault client did not stop on cancellation: %v\n%s", err, output)
	}
	select {
	case <-gate.entered:
	default:
		t.Fatal("client never entered a real mapped FUSE READ")
	}
	select {
	case <-gate.canceled:
	case <-time.After(time.Second):
		t.Fatal("forced unmount did not cancel the in-flight FUSE READ")
	}
	if mmapFixtureMounted(mountpoint) {
		t.Fatal("client failure left its FUSE mount attached")
	}
}

type mmapFaultAccess struct {
	core.Access
	entered, canceled     chan struct{}
	enterOnce, cancelOnce sync.Once
}

func (a *mmapFaultAccess) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	file, err := a.Access.OpenData(ctx, inode)
	if err != nil {
		return nil, err
	}
	return &mmapFaultFile{DataFile: file, gate: a}, nil
}

type mmapFaultFile struct {
	core.DataFile
	gate *mmapFaultAccess
}

func (f *mmapFaultFile) Read(ctx context.Context, _ []byte, _ int64) (core.ReadResult, syscall.Errno) {
	f.gate.enterOnce.Do(func() { close(f.gate.entered) })
	<-ctx.Done()
	f.gate.cancelOnce.Do(func() { close(f.gate.canceled) })
	return nil, syscall.EINTR
}
