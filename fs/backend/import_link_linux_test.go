//go:build linux

package backend

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func deviceOf(t *testing.T, path string) uint64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("stat %s has no syscall metadata", path)
	}
	return uint64(st.Dev)
}

func differentDeviceDir(t *testing.T, reference string) string {
	t.Helper()
	want := deviceOf(t, reference)
	for _, candidate := range []string{"/dev/shm", os.TempDir(), "/run", "/srv/compactfs-xfs/disk4"} {
		info, err := os.Stat(candidate)
		if err != nil || !info.IsDir() {
			continue
		}
		if deviceOf(t, candidate) != want {
			return candidate
		}
	}
	t.Skip("no mounted directory on a different device from the test temp dir")
	return ""
}

// TestLocalImportCrossDeviceSkipsStagingSync proves the device probe gates the
// link path: a source on another filesystem is refused as unsupported before
// the staging file is synced, and the caller's streaming fallback still
// publishes the bytes from the same descriptor.
func TestLocalImportCrossDeviceSkipsStagingSync(t *testing.T) {
	root := t.TempDir()
	sourceDir, err := os.MkdirTemp(differentDeviceDir(t, root), "compactfs-crossdev-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sourceDir) })
	objects, err := NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	source := importSource(t, sourceDir, []byte("cross device raw"))
	info, err := source.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if importCanLink(info, objects.Root) {
		t.Fatalf("device probe accepted a hard link across filesystems")
	}
	ctx := context.Background()
	if err := objects.ImportFile(ctx, "chunks/aa/key", source, 16); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("cross-device import err=%v, want ErrNotSupported", err)
	}
	if _, err := objects.Stat(ctx, "chunks/aa/key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("refused import published an object: %v", err)
	}
	if _, err := source.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := objects.PutImmutable(ctx, "chunks/aa/key", source, 16); err != nil {
		t.Fatalf("streaming fallback after cross-device probe: %v", err)
	}
	body, err := objects.Get(ctx, "chunks/aa/key")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	got := make([]byte, 16)
	if n, err := body.Read(got); err != nil || n != 16 || string(got) != "cross device raw" {
		t.Fatalf("fallback readback n=%d err=%v body=%q", n, err, got)
	}
}

// TestLocalImportSameDeviceKeepsLinkPath guards the probe against turning the
// zero-copy import into a silent streaming copy.
func TestLocalImportSameDeviceKeepsLinkPath(t *testing.T) {
	root := t.TempDir()
	objects, err := NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	source := importSource(t, root, []byte("same device raw"))
	info, err := source.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if !importCanLink(info, objects.Root) {
		t.Fatalf("device probe rejected a same-filesystem hard link")
	}
	if err := objects.ImportFile(context.Background(), "chunks/aa/key", source, info.Size()); err != nil {
		t.Fatal(err)
	}
	published, err := os.Stat(filepath.Join(objects.Root, "chunks/aa/key"))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(info, published) {
		t.Fatalf("same-device import copied instead of linking")
	}
}
