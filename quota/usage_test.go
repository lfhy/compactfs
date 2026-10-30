package quota

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/cache"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/metadata"
)

func TestAnalyzeReportsCompressionDedupAndQuota(t *testing.T) {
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
	store := &chunk.Store{Backend: objects, Codec: gzipCodec}
	input := bytes.Repeat([]byte("same data "), 1000)
	ref, err := store.Put(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	first, err := namespace.Create(ctx, 1, "first", metadata.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	first.Size = int64(len(input))
	first.Chunks = []chunk.Ref{ref}
	if err := namespace.Update(ctx, first); err != nil {
		t.Fatal(err)
	}
	second, err := namespace.Create(ctx, 1, "second", metadata.KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	second.Size = int64(len(input))
	second.Chunks = []chunk.Ref{ref}
	if err := namespace.Update(ctx, second); err != nil {
		t.Fatal(err)
	}
	cacheRoot := t.TempDir()
	localCache, err := cache.New(cacheRoot, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := localCache.Put(ctx, ref.Hash, []byte("cached")); err != nil {
		t.Fatal(err)
	}
	report, err := Analyze(ctx, namespace, objects, cacheRoot, int64(len(input))*3)
	if err != nil {
		t.Fatal(err)
	}
	if report.LogicalBytes != int64(len(input))*2 || report.UniqueRawBytes != int64(len(input)) {
		t.Fatalf("unexpected logical/raw usage: %+v", report)
	}
	if report.UniqueChunks != 1 || report.ReferencedChunks != 2 {
		t.Fatalf("unexpected dedup counts: %+v", report)
	}
	if report.UniqueStoredBytes != ref.StoredSize || report.BackendBytes != ref.StoredSize {
		t.Fatalf("unexpected stored usage: %+v ref=%+v", report, ref)
	}
	if report.CompressionRatio <= 1 || report.CacheBytes != int64(len("cached")) {
		t.Fatalf("unexpected compression/cache stats: %+v", report)
	}
	if report.QuotaLimitBytes != int64(len(input))*3 {
		t.Fatalf("quota limit = %d", report.QuotaLimitBytes)
	}
}
