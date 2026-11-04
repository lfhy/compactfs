package blk

import (
	"bytes"
	"context"
	"errors"
	"io"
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
)

func fixture(t *testing.T, root string, staged bool, chunkSize int) (*core.FileSystem, *meta.Namespace, func()) {
	gz, _ := codec.NewGzip(1)
	return fixtureCodec(t, root, staged, chunkSize, gz)
}

func fixtureCodec(t *testing.T, root string, staged bool, chunkSize int, algorithm codec.Codec) (*core.FileSystem, *meta.Namespace, func()) {
	t.Helper()
	engine, err := meta.OpenLog(filepath.Join(root, "metadata.log"), meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	ns, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	var raw *writer.Store
	if staged {
		raw, err = writer.Open(filepath.Join(root, "raw"), 1<<20, filepath.Join(root, "metadata.log"))
		if err != nil {
			t.Fatal(err)
		}
	}
	f, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: algorithm}, Staging: raw,
		ChunkSize: chunkSize, Workers: 2, WriteQueue: 8, Read: &core.ReadConfig{Workers: 2}})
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

type blockedCodec struct {
	codec.Codec
	entered chan struct{}
	release <-chan struct{}
}

func (c *blockedCodec) Encode(ctx context.Context, raw []byte, out io.Writer) (codec.Stats, error) {
	select {
	case c.entered <- struct{}{}:
	default:
	}
	select {
	case <-c.release:
	case <-ctx.Done():
		return codec.Stats{}, ctx.Err()
	}
	return c.Codec.Encode(ctx, raw, out)
}

func TestLocalFlushAndTrimDoNotWaitForEncoderOrResurrectData(t *testing.T) {
	release := make(chan struct{})
	gz, _ := codec.NewGzip(1)
	c := &blockedCodec{Codec: gz, entered: make(chan struct{}, 1), release: release}
	f, ns, closeStorage := fixtureCodec(t, t.TempDir(), true, 1024, c)
	defer closeStorage()
	// Always release the encoder, including when a preceding assertion fails.
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	v, err := Open(ctx, VolumeConfig{FileSystem: f, Name: "async", Size: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.WriteAt(ctx, bytes.Repeat([]byte("A"), 1024), 0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.entered:
	case <-ctx.Done():
		t.Fatal("encoder did not start")
	}
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("local FLUSH waited for compression: %v", err)
	}
	if err := v.Trim(ctx, 0, 1024); err != nil {
		t.Fatalf("TRIM waited for compression: %v", err)
	}
	if err := v.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := v.file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 1024)
	if _, err := v.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, make([]byte, 1024)) {
		t.Fatalf("late encoder resurrected discarded data: %v", err)
	}
	entry, err := ns.Get(v.file.Inode())
	if err != nil || len(entry.Chunks) != 0 {
		t.Fatalf("discarded mapping returned: %+v %v", entry.Chunks, err)
	}
}

func TestVolumeSparseIOTrimAndReopen(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "writeback"}[staged], func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			f, ns, closeStorage := fixture(t, root, staged, 1024)
			v, err := Open(ctx, VolumeConfig{FileSystem: f, Name: "disk0", Size: 8192, SyncBackend: true})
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
			v, err = Open(ctx, VolumeConfig{FileSystem: f, Name: "disk0"})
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
			if _, err := Open(ctx, VolumeConfig{FileSystem: f, Name: "disk0", Size: 16384}); err == nil {
				t.Fatal("existing volume resized")
			}
		})
	}
}

func TestVolumeGeometryAndReadOnly(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	f, _, closeStorage := fixture(t, root, false, 1024)
	v, err := Open(ctx, VolumeConfig{FileSystem: f, Name: "disk", Size: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closeStorage()
	engine, err := meta.OpenLog(filepath.Join(root, "metadata.log"), meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	gzip, _ := codec.NewGzip(1)
	if _, err := core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: gzip},
		ChunkSize: 2048, Workers: 2, WriteQueue: 8, Read: &core.ReadConfig{Workers: 2}}); err == nil {
		t.Fatal("changed chunk geometry accepted")
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	f, _, closeStorage = fixture(t, root, false, 1024)
	defer closeStorage()
	v, err = Open(ctx, VolumeConfig{FileSystem: f, Name: "disk", ReadOnly: true})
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
