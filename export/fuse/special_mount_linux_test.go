//go:build linux

package fuse

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

// This test owns its mounts, metadata, socket endpoints and file descriptors.
// It never changes an existing mount or an application's runtime directory.
func TestMountedSpecialFiles(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise kernel Unix sockets and FIFOs")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			testMountedSpecialFiles(t, engine)
		})
	}
}

func testMountedSpecialFiles(t *testing.T, engine string) {
	t.Helper()
	// Keep the application socket path comfortably below sockaddr_un's limit,
	// independently of the test name or Go's automatically generated temp name.
	work, err := os.MkdirTemp("", "cpfs-special-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(work); err != nil {
			t.Error(err)
		}
	})
	objects, err := backend.NewLocal(filepath.Join(work, "objects"))
	if err != nil {
		t.Fatal(err)
	}
	options := []option.Option{
		option.WithMetadata(meta.Options{Path: filepath.Join(work, "metadata"), Engine: engine, CacheBytes: 8 << 20}),
		option.WithChunks(&chunk.Store{Backend: objects, Codec: codec.Raw{}}),
	}
	root, _ := metadataFixture(t, options...)
	if _, err := fixtureStorage(root).Namespace().Modify(context.Background(), 1, func(entry *meta.Entry) error {
		entry.Mode, entry.UID, entry.GID = 0o700, uint32(os.Geteuid()), uint32(os.Getegid())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mountpoint := filepath.Join(work, "mnt")
	if err := os.Mkdir(mountpoint, 0o700); err != nil {
		t.Fatal(err)
	}
	var server *gofuse.Server
	unmount := func() {
		if server != nil {
			current := server
			server = nil
			if err := current.Unmount(); err != nil {
				t.Error(err)
			}
			current.Wait()
		}
	}
	defer unmount()
	mount := func() {
		t.Helper()
		server, err = Mount(root.FS, mountpoint, Options{})
		if err != nil {
			t.Fatal(err)
		}
	}
	mount()
	runtimeDir := filepath.Join(mountpoint, "app-runtime")
	if err := os.Mkdir(runtimeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	testMountedUnixSocketLifecycle(t, runtimeDir)

	stalePath := filepath.Join(runtimeDir, "stale.sock")
	stale := listenMountedUnix(t, stalePath, false)
	defer stale.Close()
	if err := os.Chmod(stalePath, 0o600); err != nil {
		_ = stale.Close()
		t.Fatal(err)
	}
	exchangeMountedUnix(t, stale, stalePath)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	staleInode := assertMountedSpecialMode(t, stalePath, os.ModeSocket, 0o600)

	fifoPath := filepath.Join(runtimeDir, "events.pipe")
	if err := unix.Mkfifo(fifoPath, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(fifoPath, 0o640); err != nil {
		t.Fatal(err)
	}
	assertMountedSpecialMode(t, fifoPath, os.ModeNamedPipe, 0o640)
	exchangeMountedFIFO(t, fifoPath)
	renamedFIFO := filepath.Join(runtimeDir, "renamed.pipe")
	if err := os.Rename(fifoPath, renamedFIFO); err != nil {
		t.Fatal(err)
	}
	assertMountedMissing(t, fifoPath)
	fifoInode := assertMountedSpecialMode(t, renamedFIFO, os.ModeNamedPipe, 0o640)
	exchangeMountedFIFO(t, renamedFIFO)
	assertMountedSpecialDirectoryTypes(t, runtimeDir)

	regularPath := filepath.Join(runtimeDir, "regular")
	regularPayload := []byte("ordinary file content survives special inode operations\x00\xff")
	regular, err := os.OpenFile(regularPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := regular.Write(regularPayload)
	syncErr := regular.Sync()
	closeErr := regular.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		t.Fatalf("regular file write: write=%v fsync=%v close=%v", writeErr, syncErr, closeErr)
	}
	assertMountedSpecialMode(t, regularPath, 0, 0o600)
	assertMountedRegularContent(t, regularPath, regularPayload)
	if err := root.FS.SyncMetadata(context.Background()); err != nil {
		t.Fatal(err)
	}
	unmount()
	if err := fixtureStorage(root).Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen both the database and the FUSE mount. A persisted socket describes
	// an inode, not a running listener or a recoverable network connection.
	root, _ = metadataFixture(t, options...)
	mount()
	if got := assertMountedSpecialMode(t, stalePath, os.ModeSocket, 0o600); got != staleInode {
		t.Fatalf("socket inode changed after reopen: got=%d want=%d", got, staleInode)
	}
	connection, err := net.DialTimeout("unix", stalePath, 5*time.Second)
	if connection != nil {
		_ = connection.Close()
	}
	if !errors.Is(err, unix.ECONNREFUSED) {
		t.Fatalf("stale socket unexpectedly has a live endpoint after reopen: %v", err)
	}
	if err := os.Remove(stalePath); err != nil {
		t.Fatal(err)
	}
	assertMountedMissing(t, stalePath)
	testMountedUnixAutoUnlink(t, stalePath)
	if got := assertMountedSpecialMode(t, renamedFIFO, os.ModeNamedPipe, 0o640); got != fifoInode {
		t.Fatalf("FIFO inode changed after reopen: got=%d want=%d", got, fifoInode)
	}
	exchangeMountedFIFO(t, renamedFIFO)
	if err := os.Remove(renamedFIFO); err != nil {
		t.Fatal(err)
	}
	assertMountedMissing(t, renamedFIFO)
	assertMountedSpecialMode(t, regularPath, 0, 0o600)
	assertMountedRegularContent(t, regularPath, regularPayload)
}

func testMountedUnixSocketLifecycle(t *testing.T, directory string) {
	t.Helper()
	testMountedUnixAutoUnlink(t, filepath.Join(directory, "daemon.sock"))
	original := filepath.Join(directory, "live.sock")
	renamed := filepath.Join(directory, "moved.sock")
	listener := listenMountedUnix(t, original, false)
	defer listener.Close()
	if err := os.Chmod(original, 0o600); err != nil {
		t.Fatal(err)
	}
	inode := assertMountedSpecialMode(t, original, os.ModeSocket, 0o600)
	client, peer := connectMountedUnix(t, listener, original)
	defer client.Close()
	defer peer.Close()
	if err := os.Rename(original, renamed); err != nil {
		t.Fatal(err)
	}
	assertMountedMissing(t, original)
	if got := assertMountedSpecialMode(t, renamed, os.ModeSocket, 0o600); got != inode {
		t.Fatalf("rename changed socket inode: got=%d want=%d", got, inode)
	}
	exchangeMountedUnix(t, listener, renamed)
	if err := os.Remove(renamed); err != nil {
		t.Fatal(err)
	}
	assertMountedMissing(t, renamed)
	// Established streams outlive unlink; future pathname lookups must fail.
	exchangeMountedUnixPair(t, client, peer)
	connection, err := net.DialTimeout("unix", renamed, 5*time.Second)
	if connection != nil {
		_ = connection.Close()
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unlinked socket still reachable by path: %v", err)
	}
	testMountedUnixAutoUnlink(t, renamed)
}

func testMountedUnixAutoUnlink(t *testing.T, path string) {
	t.Helper()
	for attempt := 0; attempt < 2; attempt++ {
		listener := listenMountedUnix(t, path, true)
		func() {
			defer listener.Close()
			if err := os.Chmod(path, 0o600); err != nil {
				t.Fatal(err)
			}
			assertMountedSpecialMode(t, path, os.ModeSocket, 0o600)
			exchangeMountedUnix(t, listener, path)
		}()
		assertMountedMissing(t, path)
	}
}

func listenMountedUnix(t *testing.T, path string, unlinkOnClose bool) *net.UnixListener {
	t.Helper()
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen %s: %v", path, err)
	}
	unixListener := listener.(*net.UnixListener)
	unixListener.SetUnlinkOnClose(unlinkOnClose)
	return unixListener
}

func connectMountedUnix(t *testing.T, listener *net.UnixListener, path string) (net.Conn, net.Conn) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	if err := listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	client, err := net.DialTimeout("unix", path, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.AcceptUnix()
	if err != nil {
		_ = client.Close()
		t.Fatal(err)
	}
	if err := client.SetDeadline(deadline); err != nil {
		_ = client.Close()
		_ = peer.Close()
		t.Fatal(err)
	}
	if err := peer.SetDeadline(deadline); err != nil {
		_ = client.Close()
		_ = peer.Close()
		t.Fatal(err)
	}
	return client, peer
}

func exchangeMountedUnix(t *testing.T, listener *net.UnixListener, path string) {
	t.Helper()
	client, peer := connectMountedUnix(t, listener, path)
	defer client.Close()
	defer peer.Close()
	exchangeMountedUnixPair(t, client, peer)
}

func exchangeMountedUnixPair(t *testing.T, client, peer net.Conn) {
	t.Helper()
	for _, transfer := range []struct {
		from, to net.Conn
		payload  []byte
	}{
		{client, peer, []byte("client request\x00to Unix server")},
		{peer, client, []byte("server response\xffto Unix client")},
	} {
		if n, err := transfer.from.Write(transfer.payload); err != nil || n != len(transfer.payload) {
			t.Fatalf("socket write: bytes=%d err=%v", n, err)
		}
		got := make([]byte, len(transfer.payload))
		if _, err := io.ReadFull(transfer.to, got); err != nil || !bytes.Equal(got, transfer.payload) {
			t.Fatalf("socket read: payload=%q err=%v", got, err)
		}
	}
}

func exchangeMountedFIFO(t *testing.T, path string) {
	t.Helper()
	// This rendezvous is handled by the kernel, not by opening a chunk-backed
	// regular file: a nonblocking writer must fail until a reader exists.
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if fd >= 0 {
		_ = unix.Close(fd)
	}
	if !errors.Is(err, unix.ENXIO) {
		t.Fatalf("FIFO writer without reader: fd=%d err=%v", fd, err)
	}
	reader, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(reader)
	writer, err := unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if writer >= 0 {
			_ = unix.Close(writer)
		}
	}()
	payload := []byte("named pipe data does not become object storage\x00\xff")
	if n, err := unix.Write(writer, payload); err != nil || n != len(payload) {
		t.Fatalf("FIFO write: bytes=%d err=%v", n, err)
	}
	polls := []unix.PollFd{{Fd: int32(reader), Events: unix.POLLIN}}
	if n, err := unix.Poll(polls, 5000); err != nil || n != 1 || polls[0].Revents&unix.POLLIN == 0 {
		t.Fatalf("FIFO read readiness: ready=%d events=%x err=%v", n, polls[0].Revents, err)
	}
	got := make([]byte, len(payload))
	if n, err := unix.Read(reader, got); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("FIFO read: bytes=%d payload=%q err=%v", n, got, err)
	}
	if err := unix.Close(writer); err != nil {
		t.Fatal(err)
	}
	writer = -1
	if n, err := unix.Read(reader, got); err != nil || n != 0 {
		t.Fatalf("FIFO must reach EOF after its writer closes: bytes=%d err=%v", n, err)
	}
}

func assertMountedSpecialMode(t *testing.T, path string, kind os.FileMode, mode os.FileMode) uint64 {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatal(err)
	}
	if info.Mode().Type() != kind || info.Mode().Perm() != mode || st.Uid != uint32(os.Geteuid()) || st.Gid != uint32(os.Getegid()) || (kind != 0 && st.Size != 0) {
		t.Fatalf("inode %s: type=%v mode=%o uid=%d gid=%d size=%d", path, info.Mode().Type(), info.Mode().Perm(), st.Uid, st.Gid, st.Size)
	}
	return st.Ino
}

func assertMountedMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("removed path %s remains: %v", path, err)
	}
}

func assertMountedRegularContent(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("regular file content: got=%q want=%q err=%v", got, want, err)
	}
}

func assertMountedSpecialDirectoryTypes(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]os.FileMode{"stale.sock": os.ModeSocket, "renamed.pipe": os.ModeNamedPipe}
	for _, entry := range entries {
		kind, ok := want[entry.Name()]
		if !ok || entry.Type() != kind {
			t.Fatalf("directory entry %s: type=%v expected=%v known=%v", entry.Name(), entry.Type(), kind, ok)
		}
		delete(want, entry.Name())
	}
	if len(want) != 0 {
		t.Fatalf("special entries missing from readdir: %v", want)
	}
}
