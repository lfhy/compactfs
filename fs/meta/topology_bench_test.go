package meta

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
)

// MemoryEngine, two empty files, one mutator and parallel LookupAttr readers.
// Allocations include the concurrent mutator; this is neither a disk nor FUSE
// throughput measurement. Run before/after with the same process CPU limit.
func BenchmarkNamespaceTopologyReadContention(b *testing.B) {
	for _, operation := range []string{"link-unlink", "rename", "exchange"} {
		b.Run(operation, func(b *testing.B) {
			ctx := context.Background()
			engine := NewMemoryEngine()
			defer engine.Close()
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				b.Fatal(err)
			}
			file, err := ns.Create(ctx, 1, "file", KindFile, 0600, 0, 0)
			if err != nil {
				b.Fatal(err)
			}
			other, err := ns.Create(ctx, 1, "unrelated", KindFile, 0600, 0, 0)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := ns.Create(ctx, 1, "target", KindFile, 0600, 0, 0); err != nil {
				b.Fatal(err)
			}
			var pairs atomic.Uint64
			stop, done := make(chan struct{}), make(chan error, 1)
			start := make(chan struct{})
			go func() {
				<-start
				for {
					select {
					case <-stop:
						done <- nil
						return
					default:
					}
					var err error
					switch operation {
					case "link-unlink":
						_, err = ns.Link(ctx, file.Inode, 1, "alias")
						if err == nil {
							_, err = ns.Unlink(ctx, 1, "alias", UnlinkAny)
						}
					case "rename":
						_, err = ns.RenameEntry(ctx, 1, "file", 1, "renamed")
						if err == nil {
							_, err = ns.RenameEntry(ctx, 1, "renamed", 1, "file")
						}
					case "exchange":
						_, err = ns.RenameEntryFlags(ctx, 1, "file", 1, "target", RenameExchange)
						if err == nil {
							_, err = ns.RenameEntryFlags(ctx, 1, "file", 1, "target", RenameExchange)
						}
					}
					if err != nil {
						done <- err
						return
					}
					pairs.Add(1)
				}
			}()
			b.ReportAllocs()
			b.ResetTimer()
			close(start)
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					entry, err := ns.LookupAttr(1, "unrelated")
					if err != nil || entry.Inode != other.Inode {
						b.Errorf("unrelated lookup: %+v %v", entry, err)
						return
					}
				}
			})
			b.StopTimer()
			completedPairs := pairs.Load()
			close(stop)
			if err := <-done; err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(completedPairs*2)/b.Elapsed().Seconds(), "mutations/s")
			b.ReportMetric(float64(completedPairs), "mutation-pairs")
			b.ReportMetric(float64(b.N), "lookups")
			b.ReportMetric(float64(runtime.GOMAXPROCS(0)), "lookup-workers")
			if err := ns.Snapshot().Validate(); err != nil {
				b.Fatal(err)
			}
		})
	}
}
