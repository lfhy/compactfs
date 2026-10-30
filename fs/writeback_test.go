package fs

import (
	"bytes"
	"context"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/metadata"
)

func TestWritebackAggregatesPartialChunks(t *testing.T) {
	ctx := context.Background()
	namespace, err := metadata.OpenNamespace(ctx, metadata.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	objects := backend.NewMemory()
	gzipCodec, err := codec.NewGzip(1)
	if err != nil {
		t.Fatal(err)
	}
	filesystem, err := New(Config{
		Namespace:  namespace,
		Chunks:     &chunk.Store{Backend: objects, Codec: gzipCodec},
		ChunkSize:  4 * 1024 * 1024,
		Workers:    2,
		WriteQueue: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	entry, err := namespace.Create(ctx, 1, "file", metadata.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle{node: &Node{FS: filesystem, Entry: entry}}
	for i, value := range []byte("ABCDEFGH") {
		block := bytes.Repeat([]byte{value}, 1024*1024)
		if err := handle.writeBuffered(ctx, block, int64(i)*1024*1024); err != nil {
			t.Fatal(err)
		}
	}
	if err := handle.flush(ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := namespace.Get(entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Size != 8*1024*1024 || len(stored.Chunks) != 2 {
		t.Fatalf("unexpected flushed metadata: size=%d chunks=%d", stored.Size, len(stored.Chunks))
	}
	if got := len(objectsObjects(t, objects)); got != 2 {
		t.Fatalf("partial writes created %d objects, want two compressed chunks", got)
	}
	output := make([]byte, 8*1024*1024)
	handle.mu.Lock()
	data, err := handle.readAt(ctx, output, 0)
	handle.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for i, value := range []byte("ABCDEFGH") {
		want := bytes.Repeat([]byte{value}, 1024*1024)
		if !bytes.Equal(data[i*1024*1024:(i+1)*1024*1024], want) {
			t.Fatalf("chunk %d content mismatch", i)
		}
	}
}

func TestNewConfiguresCPUFallbackForFPGA(t *testing.T) {
	ctx := context.Background()
	namespace, err := metadata.OpenNamespace(ctx, metadata.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	store := &chunk.Store{Backend: backend.NewMemory(), Codec: &codec.FPGA{}}
	filesystem, err := New(Config{Namespace: namespace, Chunks: store, Workers: 1, WriteQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	if store.Fallback == nil || store.Fallback.Name() != "zstd" {
		t.Fatalf("FPGA fallback = %v, want zstd codec", store.Fallback)
	}
}

func TestQuotaRejectsLogicalGrowth(t *testing.T) {
	ctx := context.Background()
	namespace, err := metadata.OpenNamespace(ctx, metadata.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	gzipCodec, err := codec.NewGzip(0)
	if err != nil {
		t.Fatal(err)
	}
	filesystem, err := New(Config{
		Namespace:  namespace,
		Chunks:     &chunk.Store{Backend: backend.NewMemory(), Codec: gzipCodec},
		ChunkSize:  4 * 1024 * 1024,
		QuotaBytes: 1 * 1024 * 1024,
		Workers:    1,
		WriteQueue: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	entry, err := namespace.Create(ctx, 1, "quota-file", metadata.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle{node: &Node{FS: filesystem, Entry: entry}}
	if _, errno := handle.Write(ctx, make([]byte, 2*1024*1024), 0); errno != syscall.ENOSPC {
		t.Fatalf("quota write errno = %v, want ENOSPC", errno)
	}
	stored, err := namespace.Get(entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Size != 0 {
		t.Fatalf("quota-rejected write changed metadata size to %d", stored.Size)
	}
}

func objectsObjects(t *testing.T, objects backend.Backend) []backend.Object {
	t.Helper()
	items, err := objects.List(context.Background(), "chunks/")
	if err != nil {
		t.Fatal(err)
	}
	return items
}
