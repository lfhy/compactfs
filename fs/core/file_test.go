package core

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func fileFixture(t *testing.T, staged bool) *FileSystem {
	t.Helper()
	engine := meta.NewMemoryEngine()
	ns, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	var raw *writer.Store
	if staged {
		root := t.TempDir()
		raw, err = writer.Open(filepath.Join(root, "raw"), 1<<20, filepath.Join(root, "metadata.log"))
		if err != nil {
			t.Fatal(err)
		}
	}
	f, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		Staging: raw, ChunkSize: 1024, Workers: 2, WriteQueue: 4, Read: &ReadConfig{Workers: 2}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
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
	})
	return f
}

func TestFileAttributesPreserveBufferedWrites(t *testing.T) {
	for _, staged := range []bool{false, true} {
		name := "direct"
		if staged {
			name = "staged"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			storage := fileFixture(t, staged)
			file, err := storage.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte("original"), 191)
			if _, err := file.WriteAt(ctx, data, 0); err != nil {
				t.Fatal(err)
			}
			info, err := file.Stat(ctx)
			if err != nil || info.Size != int64(len(data)) || len(info.Chunks) != 0 {
				t.Fatalf("buffered Stat: %+v, %v", info, err)
			}
			if err := file.Truncate(ctx, 1100); err != nil {
				t.Fatal(err)
			}
			if err := file.Truncate(ctx, 1600); err != nil {
				t.Fatal(err)
			}
			want := make([]byte, 1600)
			copy(want, data[:1100])
			got := make([]byte, len(want)+1)
			if n, err := file.ReadAt(ctx, got, 0); n != len(want) || !errors.Is(err, io.EOF) || !bytes.Equal(got[:n], want) {
				t.Fatalf("truncate and extend: n=%d err=%v equal=%v", n, err, bytes.Equal(got[:n], want))
			}
			mode, uid, gid := uint32(0o640), uint32(123), uint32(456)
			if _, err := file.SetAttr(ctx, AttrUpdate{Mode: &mode, UID: &uid, GID: &gid}); err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("end"), 1597); err != nil {
				t.Fatal(err)
			}
			copy(want[1597:], "end")
			modified := time.Unix(1700000000, 123).UTC()
			if _, err := file.SetAttr(ctx, AttrUpdate{ModTime: &modified}); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			reopened, err := storage.OpenFile(ctx, 1, "file")
			if err != nil {
				t.Fatal(err)
			}
			info, err = reopened.Stat(ctx)
			if err != nil || info.Size != 1600 || info.Mode != mode || info.UID != uid || info.GID != gid || !info.ModTime.Equal(modified) {
				t.Fatalf("reopened attributes: %+v, %v", info, err)
			}
			if n, err := reopened.ReadAt(ctx, got[:len(want)], 0); err != nil || n != len(want) || !bytes.Equal(got[:n], want) {
				t.Fatalf("reopened content: n=%d, err=%v", n, err)
			}
			if err := reopened.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := file.Stat(ctx); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("closed Stat: %v", err)
			}
			if err := file.Truncate(ctx, 0); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("closed Truncate: %v", err)
			}
		})
	}
}

func TestFileCloseLocalPreservesDataAndClosesHandle(t *testing.T) {
	for _, staged := range []bool{false, true} {
		name := "direct"
		if staged {
			name = "staged"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			storage := fileFixture(t, staged)
			file, err := storage.CreateFile(ctx, 1, "local-close", 0)
			if err != nil {
				t.Fatal(err)
			}
			data := []byte("pending local tail")
			if _, err := file.WriteAt(ctx, data, 0); err != nil {
				t.Fatal(err)
			}
			if err := file.CloseLocal(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := file.ReadAt(ctx, data, 0); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("local close retained an active handle: %v", err)
			}
			reopened, err := storage.OpenFile(ctx, 1, "local-close")
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(data))
			if _, err := reopened.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("reopened local tail: %q %v", got, err)
			}
			if err := reopened.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
