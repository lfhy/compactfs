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

func benchmarkLinkFixture(b *testing.B) *FileSystem {
	b.Helper()
	engine := meta.NewMemoryEngine()
	ns, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		b.Fatal(err)
	}
	f, err := New(Config{
		Namespace:  ns,
		Chunks:     &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize:  1024,
		Workers:    1,
		WriteQueue: 4,
		Read:       &ReadConfig{Workers: 1},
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
	return f
}

func benchmarkLinkWithAttr(f *FileSystem, ctx context.Context, inode, parent uint64, name string) (meta.Entry, error) {
	f.topologyMu.Lock()
	entry, err := f.namespace.Link(ctx, inode, parent, name)
	f.topologyMu.Unlock()
	if err != nil {
		return meta.Entry{}, err
	}
	entry, err = f.Attr(inode)
	entry.Parent, entry.Name = parent, name
	return entry, err
}

// BenchmarkLinkClosedFile compares the optimized closed-file path with the
// previous second-attribute-query path. Both cases execute the same metadata
// mutation and use unique aliases; setup is outside the timed region.
func BenchmarkLinkClosedFile(b *testing.B) {
	for _, fast := range []bool{true, false} {
		name := "fast"
		if !fast {
			name = "baseline"
		}
		b.Run(name, func(b *testing.B) {
			ctx := context.Background()
			f := benchmarkLinkFixture(b)
			entry, err := f.Create(ctx, 1, "source", meta.KindFile, 0o644, 0, 0)
			if err != nil {
				b.Fatal(err)
			}
			if b.N > 0 {
				names := make([]string, b.N)
				for i := range names {
					names[i] = fmt.Sprintf("alias-%08d", i)
				}
				b.ResetTimer()
				for i, alias := range names {
					if fast {
						_, err = f.Link(ctx, entry.Inode, 1, alias)
					} else {
						_, err = benchmarkLinkWithAttr(f, ctx, entry.Inode, 1, alias)
					}
					if err != nil {
						b.Fatalf("link %d: %v", i, err)
					}
				}
			}
		})
	}
}
