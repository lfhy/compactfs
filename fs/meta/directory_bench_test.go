package meta

import (
	"context"
	"fmt"
	"testing"
)

// BenchmarkDirectoryRAMPage measures accepted Namespace paging only. The
// MemoryEngine fixture, indexes, and validation are outside the timer. This is
// neither FUSE nor disk throughput and does not establish a sync boundary.
func BenchmarkDirectoryRAMPage(b *testing.B) {
	ctx := context.Background()
	for _, count := range []int{1024, 100000} {
		b.Run(fmt.Sprintf("entries=%d", count), func(b *testing.B) {
			ns := directoryBenchmarkNamespace(b, count)
			for _, start := range []int{0, count / 2, count - 256} {
				b.Run(fmt.Sprintf("start=%d/page=256", start), func(b *testing.B) {
					cursor := ""
					if start != 0 {
						cursor = fmt.Sprintf("file-%09d", start-1)
					}
					page, err := ns.ReadDirPage(ctx, 1, cursor, 256)
					if err != nil || len(page) != 256 {
						b.Fatal(len(page), err)
					}
					for i, entry := range page {
						if entry.Inode != uint64(start+i+2) || entry.Name != fmt.Sprintf("file-%09d", start+i) || entry.Chunks != nil || entry.Xattrs != nil {
							b.Fatal("invalid page", entry)
						}
					}
					var checksum uint64
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						page, err = ns.ReadDirPage(ctx, 1, cursor, 256)
						if err != nil || len(page) != 256 {
							b.Fatal(len(page), err)
						}
						checksum += page[0].Inode + page[255].Inode
					}
					b.StopTimer()
					want := uint64(b.N) * uint64(2*start+259)
					if checksum != want {
						b.Fatal("page checksum", checksum, want)
					}
				})
			}
		})
	}
}

func directoryBenchmarkNamespace(b *testing.B, count int) *Namespace {
	b.Helper()
	ctx := context.Background()
	image := NewSnapshot()
	image.NextInode = uint64(count + 2)
	image.Dentries = make([]Dentry, count)
	for i := 0; i < count; i++ {
		inode, name := uint64(i+2), fmt.Sprintf("file-%09d", i)
		image.Entries[inode] = Entry{Inode: inode, Parent: 1, Name: name, Kind: KindFile, Mode: 0o644}
		image.Dentries[i] = Dentry{Parent: 1, Name: name, Inode: inode}
	}
	engine := NewMemoryEngine()
	b.Cleanup(func() { _ = engine.Close() })
	if err := (&EngineStore{Engine: engine}).Save(ctx, image); err != nil {
		b.Fatal(err)
	}
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		b.Fatal(err)
	}
	return ns
}

// BenchmarkDirectoryRAMNames uses the exact same fixture, positions, timer and
// checksum as BenchmarkDirectoryRAMPage, with compact name/type output. These
// are paired RAM API measurements, not FUSE or persistent-engine throughput.
func BenchmarkDirectoryRAMNames(b *testing.B) {
	ctx := context.Background()
	for _, count := range []int{1024, 100000} {
		b.Run(fmt.Sprintf("entries=%d", count), func(b *testing.B) {
			ns := directoryBenchmarkNamespace(b, count)
			for _, start := range []int{0, count / 2, count - 256} {
				b.Run(fmt.Sprintf("start=%d/page=256", start), func(b *testing.B) {
					cursor := ""
					if start != 0 {
						cursor = fmt.Sprintf("file-%09d", start-1)
					}
					page, err := ns.ReadDirNames(ctx, 1, cursor, 256)
					if err != nil || len(page) != 256 {
						b.Fatal(len(page), err)
					}
					for i, entry := range page {
						if entry.Inode != uint64(start+i+2) || entry.Name != fmt.Sprintf("file-%09d", start+i) || entry.Kind != KindFile {
							b.Fatal("invalid compact page", entry)
						}
					}
					var checksum uint64
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						page, err = ns.ReadDirNames(ctx, 1, cursor, 256)
						if err != nil || len(page) != 256 {
							b.Fatal(len(page), err)
						}
						checksum += page[0].Inode + page[255].Inode
					}
					b.StopTimer()
					want := uint64(b.N) * uint64(2*start+259)
					if checksum != want {
						b.Fatal("compact page checksum", checksum, want)
					}
				})
			}
		})
	}
}
