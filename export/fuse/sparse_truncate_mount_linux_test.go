//go:build linux

package fuse

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

type sparseTruncateWrite struct {
	offset int64
	data   []byte
}

type sparseTruncateCase struct {
	name         string
	writes       []sparseTruncateWrite
	grow, shrink int64
	reexpand     int64
}

func TestMountedSparseTruncate(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise sparse truncate and remount")
	}
	const window = 4 << 20
	sparseWrites := []sparseTruncateWrite{
		{offset: 0, data: []byte("prefix")},
		{offset: 2*window + 17, data: []byte("this tail must not return after truncate and re-extension")},
	}
	cases := []sparseTruncateCase{
		{name: "short-ref", writes: []sparseTruncateWrite{{data: []byte{0xa7}}}, grow: 512 << 10, shrink: 256 << 10, reexpand: 512 << 10},
		{name: "all-hole", grow: 3 * window, shrink: 2*window - 1, reexpand: 3 * window},
		{name: "stored-tail-after-hole", writes: sparseWrites, grow: 3 * window, shrink: 2*window + 20, reexpand: 3 * window},
		{name: "hole-tail-before-ref", writes: sparseWrites, grow: 3 * window, shrink: window + 37, reexpand: 3 * window},
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, test := range cases {
			t.Run(engine+"/"+test.name, func(t *testing.T) {
				testMountedSparseTruncate(t, engine, window, test)
			})
		}
	}
}

func testMountedSparseTruncate(t *testing.T, engine string, window int, test sparseTruncateCase) {
	t.Helper()
	work := t.TempDir()
	objects, err := backend.NewLocal(filepath.Join(work, "objects"))
	if err != nil {
		t.Fatal(err)
	}
	options := []option.Option{
		option.WithMetadata(meta.Options{Path: filepath.Join(work, "metadata"), Engine: engine, CacheBytes: 8 << 20}),
		option.WithChunks(&chunk.Store{Backend: objects, Codec: codec.Raw{}}),
		option.WithChunkSize(window), option.WithSyncBackend(true),
	}
	root, _ := metadataFixture(t, options...)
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
	path := filepath.Join(mountpoint, "sparse")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	want := make([]byte, int(test.grow))
	for _, write := range test.writes {
		if n, err := file.WriteAt(write.data, write.offset); err != nil || n != len(write.data) {
			t.Fatalf("write at %d: n=%d err=%v", write.offset, n, err)
		}
		copy(want[int(write.offset):], write.data)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(test.grow); err != nil {
		t.Fatalf("initial sparse extension to %d: %v", test.grow, err)
	}
	assertMountedSparseContents(t, path, want)
	if err := file.Truncate(test.shrink); err != nil {
		t.Fatalf("sparse shrink %d -> %d: %v", test.grow, test.shrink, err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	want = want[:int(test.shrink)]
	assertMountedSparseContents(t, path, want)
	if err := root.FS.SyncMetadata(context.Background()); err != nil {
		t.Fatal(err)
	}
	unmount()
	if err := fixtureStorage(root).Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen the actual database and backend, not just the mount, before checking
	// persistence and that discarded data cannot reappear in the expanded range.
	root, _ = metadataFixture(t, options...)
	mount()
	assertMountedSparseContents(t, path, want)
	if err := os.Truncate(path, test.reexpand); err != nil {
		t.Fatalf("re-extension to %d: %v", test.reexpand, err)
	}
	extended := make([]byte, int(test.reexpand))
	copy(extended, want)
	assertMountedSparseContents(t, path, extended)
	if err := root.FS.SyncMetadata(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func assertMountedSparseContents(t *testing.T, path string, want []byte) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil || info.Size() != int64(len(want)) {
		t.Fatalf("sparse size: info=%v want=%d err=%v", info, len(want), err)
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("sparse content: got=%d want=%d err=%v", len(got), len(want), err)
	}
}
