//go:build linux

package fuse

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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

func TestMountedHardlinks(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise kernel hardlinks")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			mode := "direct"
			if staged {
				mode = "staging"
			}
			t.Run(engine+"/"+mode, func(t *testing.T) {
				testMountedHardlinks(t, engine, staged)
			})
		}
	}
}

func testMountedHardlinks(t *testing.T, engine string, staged bool) {
	t.Helper()
	const window, quota = 4096, 32 * 1024
	work, err := os.MkdirTemp("", "cpfs-hardlink-")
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
	openStorage := func() (*core.FileSystem, func()) {
		t.Helper()
		var raw *writer.Store
		if staged {
			raw, err = writer.Open(filepath.Join(work, "raw"), 16*window, filepath.Join(work, "metadata"))
			if err != nil {
				t.Fatal(err)
			}
		}
		storage, err := core.New(core.Config{
			Metadata: &meta.Options{Path: filepath.Join(work, "metadata"), Engine: engine, CacheBytes: 8 << 20},
			Chunks:   &chunk.Store{Backend: objects, Codec: codec.Raw{}},
			Read:     &core.ReadConfig{},
		}, option.WithStaging(raw), option.WithChunkSize(window), option.WithQuotaBytes(quota), option.WithWorkers(2))
		if err != nil {
			if raw != nil {
				_ = raw.Close()
			}
			t.Fatal(err)
		}
		var once sync.Once
		closeStorage := func() {
			once.Do(func() {
				if err := storage.Close(); err != nil {
					t.Error(err)
				}
				if raw != nil {
					if err := raw.Close(); err != nil {
						t.Error(err)
					}
				}
			})
		}
		t.Cleanup(closeStorage)
		return storage, closeStorage
	}
	storage, closeStorage := openStorage()
	if _, err := storage.Namespace().Modify(context.Background(), 1, func(entry *meta.Entry) error {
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
		server, err = Mount(storage, mountpoint, Options{})
		if err != nil {
			t.Fatal(err)
		}
	}
	mount()
	left, right := filepath.Join(mountpoint, "left"), filepath.Join(mountpoint, "right")
	for _, directory := range []string{left, right} {
		if err := os.Mkdir(directory, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	original, alias := filepath.Join(left, "original"), filepath.Join(left, "alias")
	want := make([]byte, 2*window+37)
	for i := range want {
		want[i] = byte(i*31 + i/17)
	}
	first, err := os.OpenFile(original, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	writeMountedHardlink(t, first, want, 0)
	entries, err := os.ReadDir(left)
	if err != nil || len(entries) != 1 || entries[0].Name() != "original" {
		t.Fatalf("read directory before hardlink: entries=%v err=%v", entries, err)
	}
	if err := storage.SetResourceLimits(int64(len(want)), 0, 0); err != nil {
		t.Fatal(err)
	}
	// The quota is already full. Linking another name must reserve no bytes.
	if err := os.Link(original, alias); err != nil {
		t.Fatal(err)
	}
	inode := assertMountedHardlinkSet(t, unix.S_IFREG, 2, original, alias)
	assertMountedHardlinkUsage(t, mountpoint, uint64(len(want)), uint64(len(want)))
	if err := os.Link(original, alias); !errors.Is(err, os.ErrExist) {
		t.Fatalf("duplicate link: %v", err)
	}
	second, err := os.OpenFile(alias, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	// Both descriptors are open before either edit. Overlapping edits and an
	// edit across chunk boundaries must remain visible through the other handle.
	for _, edit := range []struct {
		file, reader *os.File
		offset       int64
		data         []byte
	}{
		{first, second, 97, bytes.Repeat([]byte("first"), 15)},
		{second, first, 117, bytes.Repeat([]byte("second"), 13)},
		{first, second, window - 7, []byte("write crosses the chunk boundary")},
	} {
		writeMountedHardlink(t, edit.file, edit.data, edit.offset)
		copy(want[int(edit.offset):], edit.data)
		assertMountedHardlinkReadAt(t, edit.reader, want)
	}
	if n, err := second.WriteAt([]byte{1}, int64(len(want))); n != 0 || !errors.Is(err, unix.ENOSPC) {
		t.Fatalf("full quota allowed growth: bytes=%d err=%v", n, err)
	}
	assertMountedHardlinkUsage(t, mountpoint, uint64(len(want)), uint64(len(want)))
	if err := storage.SetResourceLimits(quota, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(original); err != nil {
		t.Fatal(err)
	}
	assertMountedMissing(t, original)
	assertMountedHardlinkSet(t, unix.S_IFREG, 1, alias)
	edit := []byte("write through the unlinked original descriptor")
	writeMountedHardlink(t, first, edit, 11)
	copy(want[11:], edit)
	assertMountedHardlinkReadAt(t, second, want)
	assertMountedRegularContent(t, alias, want)
	sibling, moved := filepath.Join(right, "sibling"), filepath.Join(right, "moved")
	if err := os.Link(alias, sibling); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(alias, moved); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkSet(t, unix.S_IFREG, 2, sibling, moved)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	assertMountedMissing(t, original)
	assertMountedMissing(t, alias)
	assertMountedRegularContent(t, moved, want)
	// Renaming one alias over another alias of the same inode is a no-op.
	if err := os.Rename(moved, sibling); err != nil {
		t.Fatal(err)
	}
	if got := assertMountedHardlinkSet(t, unix.S_IFREG, 2, moved, sibling); got != inode {
		t.Fatalf("rename changed inode: got=%d want=%d", got, inode)
	}
	victim, victimAlias := filepath.Join(left, "victim"), filepath.Join(right, "victim-kept")
	victimData := []byte("overwritten destination still has another hardlink\x00\xff")
	writeMountedHardlinkFile(t, victim, victimData)
	if err := os.Link(victim, victimAlias); err != nil {
		t.Fatal(err)
	}
	victimInode := assertMountedHardlinkSet(t, unix.S_IFREG, 2, victim, victimAlias)
	if err := os.Rename(moved, victim); err != nil {
		t.Fatal(err)
	}
	assertMountedMissing(t, moved)
	assertMountedHardlinkSet(t, unix.S_IFREG, 2, sibling, victim)
	if got := assertMountedHardlinkSet(t, unix.S_IFREG, 1, victimAlias); got != victimInode {
		t.Fatalf("rename discarded the destination's other hardlink: got=%d want=%d", got, victimInode)
	}
	assertMountedRegularContent(t, victim, want)
	assertMountedRegularContent(t, victimAlias, victimData)
	assertMountedHardlinkUsage(t, mountpoint, quota, uint64(len(want)+len(victimData)))
	if err := os.Remove(victim); err != nil {
		t.Fatal(err)
	}
	relinked := filepath.Join(left, "relinked")
	if err := os.Link(sibling, relinked); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkSet(t, unix.S_IFREG, 2, sibling, relinked)
	if err := os.Chmod(relinked, 0o640); err != nil {
		t.Fatal(err)
	}
	assertMountedSpecialMode(t, sibling, 0, 0o640)
	if err := os.Link(left, filepath.Join(right, "directory-link")); !errors.Is(err, unix.EPERM) {
		t.Fatalf("directory hardlink: %v", err)
	}
	outside := filepath.Join(work, "outside-link")
	if err := os.Link(sibling, outside); !errors.Is(err, unix.EXDEV) {
		t.Fatalf("cross-mount hardlink: %v", err)
	}
	assertMountedMissing(t, outside)
	testMountedSpecialHardlinks(t, right)
	assertMountedHardlinkUsage(t, mountpoint, quota, uint64(len(want)+len(victimData)))
	// Release all FUSE requests before draining and closing their storage/raw
	// cache; the reopened instance then owns a fresh cache process lock.
	unmount()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	var syncErr error
	if staged {
		syncErr = storage.Sync(ctx)
	} else {
		// Direct writes were confirmed by each file's fsync; backend drain
		// exists only when a separate raw writeback cache is configured.
		syncErr = storage.SyncMetadata(ctx)
	}
	if syncErr != nil {
		cancel()
		t.Fatal(syncErr)
	}
	cancel()
	closeStorage()
	storage, closeStorage = openStorage()
	mount()
	if got := assertMountedHardlinkSet(t, unix.S_IFREG, 2, sibling, relinked); got != inode {
		t.Fatalf("aliases lost their shared inode after reopen: got=%d want=%d", got, inode)
	}
	if got := assertMountedHardlinkSet(t, unix.S_IFREG, 1, victimAlias); got != victimInode {
		t.Fatalf("replaced destination alias changed after reopen: got=%d want=%d", got, victimInode)
	}
	for _, path := range []string{original, alias, moved, victim} {
		assertMountedMissing(t, path)
	}
	assertMountedSpecialMode(t, relinked, 0, 0o640)
	assertMountedRegularContent(t, sibling, want)
	assertMountedRegularContent(t, relinked, want)
	assertMountedRegularContent(t, victimAlias, victimData)
	assertMountedHardlinkUsage(t, mountpoint, quota, uint64(len(want)+len(victimData)))
	reopened, err := os.OpenFile(relinked, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	edit = []byte("after reopen")
	writeMountedHardlink(t, reopened, edit, 7)
	copy(want[7:], edit)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	assertMountedRegularContent(t, sibling, want)
	if err := os.Remove(relinked); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkSet(t, unix.S_IFREG, 1, sibling)
	assertMountedHardlinkUsage(t, mountpoint, quota, uint64(len(want)+len(victimData)))
	if err := os.Remove(victimAlias); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkUsage(t, mountpoint, quota, uint64(len(want)))
	if err := os.Remove(sibling); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkUsage(t, mountpoint, quota, 0)
}

func writeMountedHardlink(t *testing.T, file *os.File, data []byte, offset int64) {
	t.Helper()
	if n, err := file.WriteAt(data, offset); err != nil || n != len(data) {
		t.Fatalf("write alias at %d: bytes=%d want=%d err=%v", offset, n, len(data), err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
}

func writeMountedHardlinkFile(t *testing.T, path string, data []byte) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	writeMountedHardlink(t, file, data, 0)
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func assertMountedHardlinkReadAt(t *testing.T, file *os.File, want []byte) {
	t.Helper()
	got := make([]byte, len(want)+1)
	n, err := file.ReadAt(got, 0)
	if n != len(want) || err != io.EOF || !bytes.Equal(got[:n], want) {
		t.Fatalf("shared alias read: bytes=%d want=%d equal=%v err=%v", n, len(want), bytes.Equal(got[:n], want), err)
	}
}

func assertMountedHardlinkSet(t *testing.T, kind uint32, links uint64, paths ...string) uint64 {
	t.Helper()
	var first unix.Stat_t
	for i, path := range paths {
		var got unix.Stat_t
		if err := unix.Lstat(path, &got); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = got
		}
		if got.Mode&unix.S_IFMT != kind || uint64(got.Nlink) != links || got.Ino != first.Ino || got.Dev != first.Dev || got.Size != first.Size {
			t.Fatalf("alias %s: type=%o inode=%d nlink=%d size=%d; expected type=%o inode=%d nlink=%d size=%d", path, got.Mode&unix.S_IFMT, got.Ino, got.Nlink, got.Size, kind, first.Ino, links, first.Size)
		}
	}
	return first.Ino
}

func assertMountedHardlinkUsage(t *testing.T, mountpoint string, quota, used uint64) {
	t.Helper()
	var capacity unix.Statfs_t
	if err := unix.Statfs(mountpoint, &capacity); err != nil {
		t.Fatal(err)
	}
	if capacity.Bsize != 4096 || capacity.Frsize != 1 || capacity.Blocks != quota || capacity.Bfree != quota-used || capacity.Bavail != quota-used {
		t.Fatalf("hardlink quota accounting: %+v; expected limit=%d used=%d", capacity, quota, used)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "df", "-B1", "--output=used", mountpoint)
	command.Env = append(os.Environ(), "LC_ALL=C")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("df alias usage: %v\n%s", err, output)
	}
	fields := strings.Fields(string(output))
	if len(fields) != 2 {
		t.Fatalf("unexpected df output: %s", output)
	}
	got, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil || got != used {
		t.Fatalf("df counted aliases as additional data: got=%q want=%d err=%v", fields[1], used, err)
	}
}

func testMountedSpecialHardlinks(t *testing.T, directory string) {
	t.Helper()
	fifo, fifoAlias := filepath.Join(directory, "fifo"), filepath.Join(directory, "fifo-alias")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(fifo, fifoAlias); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkSet(t, unix.S_IFIFO, 2, fifo, fifoAlias)
	if err := os.Remove(fifo); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkSet(t, unix.S_IFIFO, 1, fifoAlias)
	exchangeMountedFIFO(t, fifoAlias)
	if err := os.Remove(fifoAlias); err != nil {
		t.Fatal(err)
	}
	socket, socketAlias := filepath.Join(directory, "socket"), filepath.Join(directory, "socket-alias")
	listener := listenMountedUnix(t, socket, false)
	defer listener.Close()
	if err := os.Link(socket, socketAlias); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkSet(t, unix.S_IFSOCK, 2, socket, socketAlias)
	exchangeMountedUnix(t, listener, socketAlias)
	if err := os.Remove(socket); err != nil {
		t.Fatal(err)
	}
	assertMountedHardlinkSet(t, unix.S_IFSOCK, 1, socketAlias)
	exchangeMountedUnix(t, listener, socketAlias)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(socketAlias); err != nil {
		t.Fatal(err)
	}
}
