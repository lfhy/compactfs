package metadata

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/chunk"
)

// Include an unrelated large file: deletes must scale with the removed file,
// not the number of chunk records elsewhere in the namespace. Tmpfs keeps
// device latency out of this metadata CPU benchmark; fio/mdtest cover NVMe.
func BenchmarkNamespaceCreateRemove(b *testing.B) {
	for _, count := range []int{0, 2560, 65536} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			root, err := os.MkdirTemp("/dev/shm", "compactfs-meta-bench-")
			if err != nil {
				b.Skip(err)
			}
			defer os.RemoveAll(root)
			engine, err := OpenLog(filepath.Join(root, "meta.log"), LogOptions{SyncPolicy: SyncNever})
			if err != nil {
				b.Fatal(err)
			}
			defer engine.Close()
			ctx := context.Background()
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				b.Fatal(err)
			}
			large, err := ns.Create(ctx, 1, "large", KindFile, 0o600, 0, 0)
			if err != nil {
				b.Fatal(err)
			}
			large.Chunks = make([]chunk.Ref, count)
			for i := range large.Chunks {
				large.Chunks[i] = chunk.Ref{Hash: "chunk", RawSize: 4096, StoredSize: 4096, Codec: "raw"}
			}
			large.Size = int64(count) * 4096
			if err = ns.Update(ctx, large); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				entry, err := ns.Create(ctx, 1, "victim", KindFile, 0o600, 0, 0)
				if err != nil {
					b.Fatal(err)
				}
				if err = ns.Remove(ctx, entry.Inode); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
