package core

import (
	"context"
	"fmt"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// BenchmarkOpenFileManifest measures SDK open/release and manifest allocation,
// not FUSE or disk throughput. References are virtual: neither payload data nor
// a persistent metadata engine is accessed. Setup and full verification are
// outside timing. Each iteration releases its reference without adding fsync.
//
//	CGO_ENABLED=0 GOWORK=off go test ./fs/core -run '^$' \
//	  -bench '^BenchmarkOpenFileManifest$' -benchmem -benchtime=100x -cpu=1
func BenchmarkOpenFileManifest(b *testing.B) {
	for _, count := range []int{0, 1024, 65536} {
		b.Run(fmt.Sprintf("refs=%d", count), func(b *testing.B) {
			ctx := context.Background()
			engine := meta.NewMemoryEngine()
			ns, err := meta.OpenNamespace(ctx, engine)
			if err != nil {
				b.Fatal(err)
			}
			fs, err := New(Config{
				Namespace: ns,
				Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
				ChunkSize: 4 << 20, Workers: 1, WriteQueue: 4, Read: &ReadConfig{},
			})
			if err != nil {
				_ = engine.Close()
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if err := fs.Close(); err != nil {
					b.Error(err)
				}
				if err := engine.Close(); err != nil {
					b.Error(err)
				}
			})
			seed, err := ns.Create(ctx, 1, "file", meta.KindFile, 0o640, 123, 456)
			if err != nil {
				b.Fatal(err)
			}
			seed.Size = int64(count) * int64(fs.ChunkSize())
			seed.Chunks = make([]chunk.Ref, count)
			ref := chunk.Ref{Hash: chunk.Hash([]byte("virtual open benchmark reference")), RawSize: 4 << 20, StoredSize: 4 << 20, Codec: "raw"}
			for index := range seed.Chunks {
				seed.Chunks[index] = ref
			}
			if err := ns.Update(ctx, seed); err != nil {
				b.Fatal(err)
			}
			if _, err := fs.Link(ctx, seed.Inode, 1, "alias"); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for index := 0; index < b.N; index++ {
				name := "file"
				if index&1 != 0 {
					name = "alias"
				}
				file, err := fs.OpenFile(ctx, 1, name)
				if err != nil {
					b.Fatal(err)
				}
				if status := file.Release(ctx); status != 0 {
					b.Fatal(status)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(count), "manifest_refs")
			current, err := ns.Get(seed.Inode)
			if err != nil {
				b.Fatal(err)
			}
			if current.Inode != seed.Inode || current.Size != seed.Size || current.Mode != seed.Mode || current.UID != seed.UID || current.GID != seed.GID || current.Nlink != 2 || !current.ModTime.Equal(seed.ModTime) || len(current.Chunks) != count {
				b.Fatal("open/release changed inode attributes or manifest length")
			}
			for index, got := range current.Chunks {
				if got != ref {
					b.Fatalf("open/release changed reference %d", index)
				}
			}
			first, err := fs.OpenFile(ctx, 1, "file")
			if err != nil {
				b.Fatal(err)
			}
			second, err := fs.OpenFile(ctx, 1, "alias")
			if err != nil {
				b.Fatal(err)
			}
			if first.h != second.h {
				b.Fatal("aliases did not share the inode handle")
			}
			if status := first.Release(ctx); status != 0 {
				b.Fatal(status)
			}
			attr, err := second.Stat(ctx)
			if err != nil || attr.Inode != seed.Inode || attr.Size != seed.Size || attr.Nlink != 2 {
				b.Fatalf("releasing one alias changed the other: %+v %v", attr, err)
			}
			if status := second.Release(ctx); status != 0 {
				b.Fatal(status)
			}
			stats := fs.StatsSnapshot()
			if stats.BackendPutOperations != 0 || stats.BackendGetOperations != 0 || stats.QueuePendingJobs != 0 {
				b.Fatal("open/release unexpectedly accessed payload storage")
			}
		})
	}
}
