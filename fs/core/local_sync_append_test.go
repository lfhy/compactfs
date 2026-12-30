package core

import (
	"bytes"
	"context"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// 用反复同步的小写入模拟顺序日志。采用真实本地块与 bbolt，重开后完整读回每一段。
func BenchmarkPrivateLogAppend(b *testing.B) {
	for _, kind := range []string{"raw", "zstd"} {
		b.Run(kind, func(b *testing.B) {
			ctx := context.Background()
			root := b.TempDir()
			objs, err := backend.NewLocal(filepath.Join(root, "objects"))
			if err != nil {
				b.Fatal(err)
			}
			var algorithm codec.Codec = codec.Raw{}
			if kind == "zstd" {
				z, e := codec.NewZstd(1)
				if e != nil {
					b.Fatal(e)
				}
				algorithm = z
			}
			newfs := func() (*FileSystem, *chunk.Store) {
				c := &chunk.Store{Backend: objs, Codec: algorithm}
				fs, e := New(Config{Chunks: c, Metadata: &meta.Options{Path: filepath.Join(root, "meta.db"), Engine: meta.EngineBolt}, SyncBackend: true, ChunkSize: 256 << 10, Workers: 2})
				if e != nil {
					b.Fatal(e)
				}
				return fs, c
			}
			source := func(i int) []byte {
				// 高重复元数据混入确定性随机字节，使相邻日志块的内容地址不同。
				r := rand.New(rand.NewSource(int64(6321 + i)))
				p := bytes.Repeat([]byte("metadata"), 512)
				_, _ = r.Read(p[:896])
				return p
			}
			var page [128][]byte
			for i := range page {
				page[i] = source(i)
			}
			data := func(i int) []byte {
				p := page[i%len(page)]
				for k := 0; k < 8; k++ {
					p[k] = byte(uint64(i) >> (k * 8))
				}
				return p
			}
			fs, st := newfs()
			f, e := fs.CreateFile(ctx, 1, "log", 0)
			if e != nil {
				b.Fatal(e)
			}
			b.ReportAllocs()
			b.SetBytes(4096)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, e = f.WriteAt(ctx, data(i), int64(i)*4096); e != nil {
					b.Fatal(e)
				}
				if e = f.Sync(ctx, true); e != nil {
					b.Fatal(e)
				}
			}
			b.StopTimer()
			stats := st.Metrics()
			b.ReportMetric(float64(stats.BackendGetOps)/float64(b.N), "gets/op")
			b.ReportMetric(float64(stats.BackendGetBytes)/float64(b.N), "getbytes/op")
			b.ReportMetric(float64(stats.DecodeNanos)/float64(b.N), "decode-ns/op")
			if e = f.Close(ctx); e != nil {
				b.Fatal(e)
			}
			if e = fs.Close(); e != nil {
				b.Fatal(e)
			}
			fs, _ = newfs()
			f, e = fs.OpenFile(ctx, 1, "log")
			if e != nil {
				b.Fatal(e)
			}
			dst := make([]byte, 4096)
			for i := 0; i < b.N; i++ {
				n, e := f.ReadAt(ctx, dst, int64(i)*4096)
				if e != nil || n != len(dst) || !bytes.Equal(dst, data(i)) {
					b.Fatalf("offset %d, n=%d err=%v", i, n, e)
				}
			}
			if e = f.Close(ctx); e != nil {
				b.Fatal(e)
			}
			if e = fs.Close(); e != nil {
				b.Fatal(e)
			}
		})
	}
}
