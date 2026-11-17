package meta

import (
	"context"
	"fmt"
	"testing"
)

// BenchmarkNamespaceUnlinkRAM isolates unlink's complete Namespace
// operation with the real transactional RAM Engine. Seeding and complete
// post-state validation stay outside timing. Fixed benchtime controls file count.
func BenchmarkNamespaceUnlinkRAM(b *testing.B) {
	for _, shape := range []string{"final-file", "retained-file", "multilink-file", "directory"} {
		b.Run(shape, func(b *testing.B) {
			ctx := context.Background()
			engine := NewMemoryEngine()
			defer engine.Close()
			ns, err := OpenNamespace(ctx, engine)
			if err != nil {
				b.Fatal(err)
			}
			names := make([]string, b.N)
			ids := make([]uint64, b.N)
			for i := range names {
				names[i] = fmt.Sprintf("f%08d", i)
				kind := KindFile
				if shape == "directory" {
					kind = KindDirectory
				}
				entry, err := ns.Create(ctx, 1, names[i], kind, 0755, 12001, 12002)
				if err != nil {
					b.Fatal(err)
				}
				ids[i] = entry.Inode
				if shape == "multilink-file" {
					if _, err := ns.Link(ctx, entry.Inode, 1, fmt.Sprintf("a%08d", i)); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i, name := range names {
				var entry Entry
				var err error
				if shape == "retained-file" {
					entry, err = ns.UnlinkRetained(ctx, 1, name, UnlinkAny)
				} else {
					entry, err = ns.Unlink(ctx, 1, name, UnlinkAny)
				}
				if err != nil {
					b.Fatal(err)
				}
				if shape != "multilink-file" && entry.Inode != ids[i] {
					b.Fatalf("wrong removed inode %d", entry.Inode)
				}
			}
			b.StopTimer()
			snap := ns.Snapshot()
			if err := snap.Validate(); err != nil {
				b.Fatal(err)
			}
			wantEntries := 1
			if shape == "retained-file" || shape == "multilink-file" {
				wantEntries += b.N
			}
			if len(snap.Entries) != wantEntries {
				b.Fatalf("entry count %d want %d", len(snap.Entries), wantEntries)
			}
			for i, id := range ids {
				entry, exists := snap.Entries[id]
				switch shape {
				case "retained-file":
					if !exists || entry.Nlink != 0 || snap.Orphans[id] != "/"+names[i] {
						b.Fatal("retained inode lost")
					}
				case "multilink-file":
					if !exists || entry.Nlink != 1 || entry.Name != fmt.Sprintf("a%08d", i) {
						b.Fatal("alias lost")
					}
				default:
					if exists {
						b.Fatal("deleted inode still exists")
					}
				}
			}
		})
	}
}
