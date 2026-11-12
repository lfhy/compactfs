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

// BenchmarkLookupAttributes measures RAM namespace/attribute queries, without
// payload, raw cache, persistent metadata or FUSE I/O. The file is closed and
// the sparse manifest contains only virtual holes; setup/verification is untimed.
//
//	CGO_ENABLED=0 GOWORK=off go test ./fs/core -run '^$' \
//	  -bench '^BenchmarkLookupAttributes$' -benchmem -benchtime=200ms -cpu=1,8
func BenchmarkLookupAttributes(b *testing.B) {
	for _, spec := range []struct {
		name  string
		kind  meta.Kind
		count int
	}{
		{"closed-file", meta.KindFile, 0},
		{"directory", meta.KindDirectory, 0},
		{"sparse-65536", meta.KindFile, 65536},
	} {
		b.Run(spec.name, func(b *testing.B) {
			ctx := context.Background()
			engine := meta.NewMemoryEngine()
			ns, err := meta.OpenNamespace(ctx, engine)
			if err != nil {
				b.Fatal(err)
			}
			f, err := New(Config{
				Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
				ChunkSize: 4 << 20, Workers: 1, WriteQueue: 4, Read: &ReadConfig{},
			})
			if err != nil {
				_ = engine.Close()
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if err := f.Close(); err != nil {
					b.Error(err)
				}
				if err := engine.Close(); err != nil {
					b.Error(err)
				}
			})
			seed, err := ns.Create(ctx, 1, "entry", spec.kind, 0o750, 123, 456)
			if err != nil {
				b.Fatal(err)
			}
			if spec.count != 0 {
				seed.Size = int64(spec.count) * int64(f.ChunkSize())
				seed.Chunks = make([]chunk.Ref, spec.count)
				if err := ns.Update(ctx, seed); err != nil {
					b.Fatal(err)
				}
			}
			parent := uint64(1)
			name := "entry"
			if spec.kind == meta.KindFile {
				aliasDir, err := ns.Create(ctx, 1, "aliases", meta.KindDirectory, 0o750, 123, 456)
				if err != nil {
					b.Fatal(err)
				}
				seed, err = f.Link(ctx, seed.Inode, aliasDir.Inode, "alias")
				if err != nil {
					b.Fatal(err)
				}
				parent, name = aliasDir.Inode, "alias"
			}
			check := func() error {
				got, err := f.Lookup(ctx, parent, name)
				if err != nil {
					return err
				}
				if got.Inode != seed.Inode || got.Parent != parent || got.Name != name || got.Size != seed.Size || got.Kind != seed.Kind || got.Mode != seed.Mode || got.UID != seed.UID || got.GID != seed.GID || got.Nlink != seed.Nlink || !got.AccessTime.Equal(seed.AccessTime) || !got.ModTime.Equal(seed.ModTime) || !got.ChangeTime.Equal(seed.ChangeTime) || got.Chunks != nil {
					return fmt.Errorf("lookup changed dentry or attributes: %+v", got)
				}
				return nil
			}
			if err := check(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := f.Lookup(ctx, parent, name); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			b.ReportMetric(float64(spec.count), "manifest_refs")
			if err := check(); err != nil {
				b.Fatal(err)
			}
			current, err := ns.Get(seed.Inode)
			if err != nil || len(current.Chunks) != spec.count {
				b.Fatalf("manifest changed: refs=%d err=%v", len(current.Chunks), err)
			}
			for _, ref := range current.Chunks {
				if ref != (chunk.Ref{}) {
					b.Fatal("sparse hole changed")
				}
			}
			stats := f.StatsSnapshot()
			if len(f.stagedFiles) != 0 || len(f.openHandles) != 0 || stats.BackendPutOperations != 0 || stats.BackendGetOperations != 0 || stats.QueuePendingJobs != 0 {
				b.Fatal("lookup created mutable state, open owners or payload I/O")
			}
		})
	}
}
