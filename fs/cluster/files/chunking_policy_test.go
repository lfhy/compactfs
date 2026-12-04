package files

import (
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestChunkingPolicyCachedAndFallbackMatch(t *testing.T) {
	format := fsformat.Volume{Version: fsformat.CurrentVersion, CodecRegistry: fsformat.CodecRegistryVersion, ChunkSize: 1 << 20, Chunking: "fastcdc", ChunkMin: 64 << 10, ChunkAvg: 128 << 10, ChunkMax: 512 << 10, HashAlgorithm: "xxh3-128"}
	if err := format.Validate(); err != nil {
		t.Fatal(err)
	}
	fallback, err := (&Client{info: VolumeInfo{Format: format}}).chunkingPolicy()
	if err != nil {
		t.Fatal(err)
	}
	cached, err := (&Client{info: VolumeInfo{Format: format}, chunking: fallback, chunkingReady: true}).chunkingPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if cached != fallback {
		t.Fatalf("cached chunking policy differs: cached=%+v fallback=%+v", cached, fallback)
	}
}

func BenchmarkChunkingPolicyNormalize(b *testing.B) {
	format := fsformat.Volume{Version: fsformat.CurrentVersion, CodecRegistry: fsformat.CodecRegistryVersion, ChunkSize: 1 << 20, Chunking: "fastcdc", ChunkMin: 64 << 10, ChunkAvg: 128 << 10, ChunkMax: 512 << 10, HashAlgorithm: "xxh3-128"}
	c := &Client{info: VolumeInfo{Format: format}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := c.chunkingPolicy(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkChunkingPolicyCached(b *testing.B) {
	format := fsformat.Volume{Version: fsformat.CurrentVersion, CodecRegistry: fsformat.CodecRegistryVersion, ChunkSize: 1 << 20, Chunking: "fastcdc", ChunkMin: 64 << 10, ChunkAvg: 128 << 10, ChunkMax: 512 << 10, HashAlgorithm: "xxh3-128"}
	policy, err := (chunk.ChunkingOptions{Mode: format.Chunking, MinSize: int(format.ChunkMin), AvgSize: int(format.ChunkAvg), MaxSize: int(format.ChunkMax)}).Normalize(int(format.ChunkSize))
	if err != nil {
		b.Fatal(err)
	}
	c := &Client{info: VolumeInfo{Format: format}, chunking: policy, chunkingReady: true}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := c.chunkingPolicy(); err != nil {
			b.Fatal(err)
		}
	}
}
