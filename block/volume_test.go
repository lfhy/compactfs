package block

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs"
	"github.com/lfhy/compactfs/metadata"
	"github.com/lfhy/compactfs/writeback"
)

func fixture(t *testing.T, root string, staged bool, chunkSize int) (*fs.FileSystem, *metadata.Namespace, func()) {
	t.Helper()
	engine, err := metadata.OpenLog(filepath.Join(root, "metadata.log"), metadata.LogOptions{SyncPolicy: metadata.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	ns, err := metadata.OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	var raw *writeback.Store
	if staged {
		raw, err = writeback.Open(filepath.Join(root, "raw"), 1<<20, filepath.Join(root, "metadata.log"))
		if err != nil {
			t.Fatal(err)
		}
	}
	gz, _ := codec.NewGzip(1)
	f, err := fs.New(fs.Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: gz}, Staging: raw,
		ChunkSize: chunkSize, Workers: 2, WriteQueue: 8, Read: &fs.ReadConfig{Workers: 2}})
	if err != nil {
		t.Fatal(err)
	}
	return f, ns, func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
		if raw != nil {
			if err := raw.Close(); err != nil {
				t.Error(err)
			}
		}
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	}
}

func TestVolumeSparseIOTrimAndReopen(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "writeback"}[staged], func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			f, ns, closeStorage := fixture(t, root, staged, 1024)
			v, err := Open(ctx, Config{FileSystem: f, Namespace: ns, Name: "disk0", Size: 8192, SyncBackend: true})
			if err != nil {
				t.Fatal(err)
			}
			zero := make([]byte, 8192)
			got := bytes.Repeat([]byte{0xff}, 8192)
			if n, err := v.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, zero) {
				t.Fatalf("sparse read: %d %v", n, err)
			}
			want := make([]byte, 8192)
			for i := range want {
				want[i] = byte(i%251 + 1)
			}
			for _, r := range [][2]int64{{0, 512}, {512, 512}, {512, 1024}, {512, 1536}, {0, 1536}, {1200, 300}, {0, 8192}, {7168, 1024}} {
				if _, err := v.WriteAt(ctx, want, 0); err != nil {
					t.Fatal(err)
				}
				if err := v.Trim(ctx, r[0], r[1]); err != nil {
					t.Fatal(err)
				}
				expect := bytes.Clone(want)
				clear(expect[r[0] : r[0]+r[1]])
				if _, err := v.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, expect) {
					t.Fatalf("trim %v did not preserve neighbors: %v", r, err)
				}
				if err := v.Flush(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := v.Trim(ctx, 0, v.Size()); err != nil {
				t.Fatal(err)
			}
			if err := v.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			entry, err := ns.Get(v.file.Inode())
			if err != nil || len(entry.Chunks) != 0 {
				t.Fatalf("whole trim kept mappings: %+v %v", entry.Chunks, err)
			}
			if _, err := v.WriteAt(ctx, []byte("persistent tail"), 7777); err != nil {
				t.Fatal(err)
			}
			if err := v.Close(ctx); err != nil {
				t.Fatal(err)
			}
			closeStorage()
			f, ns, closeStorage = fixture(t, root, staged, 1024)
			defer closeStorage()
			v, err = Open(ctx, Config{FileSystem: f, Namespace: ns, Name: "disk0"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := v.ReadAt(ctx, got, 0); err != nil {
				t.Fatal(err)
			}
			copy(zero[7777:], "persistent tail")
			if !bytes.Equal(got, zero) {
				t.Fatal("reopen lost data or resurrected discarded bytes")
			}
			if _, err := v.WriteAt(ctx, []byte{1}, v.Size()); !errors.Is(err, syscall.EINVAL) {
				t.Fatalf("out of bounds write: %v", err)
			}
			if _, err := Open(ctx, Config{FileSystem: f, Namespace: ns, Name: "disk0", Size: 16384}); err == nil {
				t.Fatal("existing volume resized")
			}
		})
	}
}

func TestVolumeGeometryAndReadOnly(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	f, ns, closeStorage := fixture(t, root, false, 1024)
	v, err := Open(ctx, Config{FileSystem: f, Namespace: ns, Name: "disk", Size: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closeStorage()
	f, ns, closeStorage = fixture(t, root, false, 2048)
	if _, err := Open(ctx, Config{FileSystem: f, Namespace: ns, Name: "disk"}); err == nil {
		t.Fatal("changed chunk geometry accepted")
	}
	closeStorage()
	f, ns, closeStorage = fixture(t, root, false, 1024)
	defer closeStorage()
	v, err = Open(ctx, Config{FileSystem: f, Namespace: ns, Name: "disk", ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.WriteAt(ctx, []byte{1}, 0); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("read-only write: %v", err)
	}
	if err := v.Trim(ctx, 0, 512); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("read-only trim: %v", err)
	}
}
