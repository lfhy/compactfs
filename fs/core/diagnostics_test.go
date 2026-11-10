package core

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestDiagnosticsTrackWritebackAndStoreStages(t *testing.T) {
	ctx := context.Background()
	namespace, err := meta.OpenNamespace(ctx, meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	gzipCodec, err := codec.NewGzip(1)
	if err != nil {
		t.Fatal(err)
	}
	filesystem, err := New(Config{
		Namespace:  namespace,
		Chunks:     &chunk.Store{Backend: backend.NewMemory(), Codec: gzipCodec},
		ChunkSize:  1024,
		Workers:    1,
		WriteQueue: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	entry, err := namespace.Create(ctx, 1, "diagnostic.bin", meta.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle{fs: filesystem, inode: entry.Inode, name: entry.Name}
	if err := handle.writeBuffered(ctx, bytes.Repeat([]byte("a"), 1024), 0); err != nil {
		t.Fatal(err)
	}
	if err := handle.flush(ctx); err != nil {
		t.Fatal(err)
	}
	stats := filesystem.StatsSnapshot()
	if stats.HashAlgorithm != chunk.HashAlgorithm {
		t.Fatalf("hash algorithm missing from diagnostics: %q", stats.HashAlgorithm)
	}
	if stats.QueueSubmittedJobs != 1 || stats.QueueCompletedJobs != 1 || stats.QueuePendingJobs != 0 {
		t.Fatalf("queue stats = %+v", stats)
	}
	if stats.ChunkPutOperations != 1 || stats.EncodeOperations != 1 || stats.BackendPutOperations != 1 {
		t.Fatalf("stage stats = %+v", stats)
	}
	logs := filesystem.Logs(0, 10, false, "diagnostic.bin")
	if len(logs.Entries) != 1 || logs.Entries[0].Operation != "put" {
		t.Fatalf("diagnostic logs = %+v", logs)
	}
}
