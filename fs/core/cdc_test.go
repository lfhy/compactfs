package core

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

func TestContentChunksRandomIOReopenAndBackup(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("writeback=%t", staged), func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			name := filepath.Join(root, "metadata.db")
			objects := backend.NewMemory()
			options := chunk.ChunkingOptions{Mode: chunk.FastCDC, MinSize: 1024, AvgSize: 4096, MaxSize: 16384}
			open := func() (*FileSystem, *meta.BoltEngine, *writer.Store) {
				e, err := meta.OpenBolt(name, meta.BoltOptions{})
				if err != nil {
					t.Fatal(err)
				}
				ns, err := meta.OpenNamespace(ctx, e)
				if err != nil {
					t.Fatal(err)
				}
				var raw *writer.Store
				if staged {
					raw, err = writer.Open(filepath.Join(root, "raw"), 2<<20, name)
					if err != nil {
						t.Fatal(err)
					}
				}
				gzip, err := codec.NewGzip(1)
				if err != nil {
					t.Fatal(err)
				}
				f, err := New(Config{Namespace: ns, Chunks: &chunk.Store{Backend: objects, Codec: gzip}, Staging: raw, ChunkSize: 128 << 10, Chunking: options, Workers: 2, WriteQueue: 4, Read: &ReadConfig{CacheBytes: 512 << 10, Workers: 2, Ahead: 2}})
				if err != nil {
					t.Fatal(err)
				}
				return f, e, raw
			}
			close := func(f *FileSystem, e *meta.BoltEngine, raw *writer.Store) {
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
				if raw != nil {
					if err := raw.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if err := e.Close(); err != nil {
					t.Fatal(err)
				}
			}
			f, e, raw := open()
			file, err := f.CreateFile(ctx, 1, "cdc", 0)
			if err != nil {
				t.Fatal(err)
			}
			want := make([]byte, (1<<20)+777)
			_, _ = rand.New(rand.NewSource(5)).Read(want)
			for off := 0; off < len(want); {
				count := min(31003, len(want)-off)
				if _, err := file.WriteAt(ctx, want[off:off+count], int64(off)); err != nil {
					t.Fatal(err)
				}
				off += count
			}
			if err := file.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			patch := bytes.Repeat([]byte("overwrite\n"), 1000)
			position := int64((128 << 10) - 333)
			if _, err := file.WriteAt(ctx, patch, position); err != nil {
				t.Fatal(err)
			}
			copy(want[position:], patch)
			if err := file.Discard(ctx, 200000, 240000); err != nil {
				t.Fatal(err)
			}
			clear(want[200000:440000])
			size := int64(700003)
			if err := file.Truncate(ctx, size); err != nil {
				t.Fatal(err)
			}
			want = want[:size]
			size += 160007
			if err := file.Truncate(ctx, size); err != nil {
				t.Fatal(err)
			}
			want = append(want, make([]byte, 160007)...)
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			report, err := quota.Analyze(ctx, f.namespace, objects, "", 0)
			if err != nil || report.ReferencedChunks < 10 {
				t.Fatalf("quota did not count leaf chunks: %+v %v", report, err)
			}
			backup := meta.BackupStore{Backend: objects, VolumeID: f.namespace.VolumeID()}
			info, err := backup.Create(ctx, f)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := meta.RestoreBoltBackup(ctx, objects, info, filepath.Join(root, "recovered.db")); err != nil {
				t.Fatal(err)
			}
			close(f, e, raw)
			f, e, raw = open()
			defer close(f, e, raw)
			file, err = f.OpenFile(ctx, 1, "cdc")
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(want))
			if _, err := file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("CDC reopen bytes mismatch: %v", err)
			}
			// A cross-child/cross-window range resolves independently of how the
			// original write requests were sized.
			got = make([]byte, 42000)
			if _, err := file.ReadAt(ctx, got, 125555); err != nil || !bytes.Equal(got, want[125555:167555]) {
				t.Fatalf("range read mismatch: %v", err)
			}
		})
	}
}

func TestContentChunkPolicyIsVolumeIdentity(t *testing.T) {
	ctx := context.Background()
	ns, err := meta.OpenNamespace(ctx, meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	config := Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 65536, Chunking: chunk.ChunkingOptions{Mode: chunk.FastCDC}, Read: &ReadConfig{}}
	f, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	config.Chunking = chunk.ChunkingOptions{Mode: chunk.Fixed}
	if _, err := New(config); err == nil {
		t.Fatal("volume accepted a different chunking policy")
	}
}
