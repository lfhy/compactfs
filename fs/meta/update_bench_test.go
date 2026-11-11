package meta

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

// BenchmarkNamespaceUpdateManifest measures metadata, not file data throughput.
// It uses the real bbolt EngineStore with normal asynchronous namespace updates.
// The timed final Barrier waits for every accepted native KV transaction; this
// is a batch commit boundary, not a per-operation fsync or power-loss guarantee.
// Dataset creation and persisted-record verification are outside the timer.
//
// A short reproducible run is:
//
//	CGO_ENABLED=0 GOWORK=off go test ./fs/meta -run '^$' \
//	  -bench '^BenchmarkNamespaceUpdateManifest$' -benchmem -benchtime=20x -cpu=1
func BenchmarkNamespaceUpdateManifest(b *testing.B) {
	ctx := context.Background()
	baseTime := time.Unix(1700000000, 0).UTC()
	refA := chunk.Ref{Hash: chunk.Hash([]byte("metadata benchmark original")), RawSize: 4096, StoredSize: 4096, Codec: "raw"}
	refB := chunk.Ref{Hash: chunk.Hash([]byte("metadata benchmark replacement")), RawSize: 4096, StoredSize: 4096, Codec: "raw"}
	for _, layout := range []string{"sparse", "full"} {
		b.Run(layout, func(b *testing.B) {
			for _, count := range []int{1, 1024, 65536} {
				b.Run(fmt.Sprintf("refs=%d", count), func(b *testing.B) {
					engine, err := OpenBolt(filepath.Join(b.TempDir(), "metadata.db"), BoltOptions{SyncPolicy: SyncNever})
					if err != nil {
						b.Fatal(err)
					}
					defer engine.Close()
					ns, err := OpenNamespace(ctx, engine)
					if err != nil {
						b.Fatal(err)
					}
					seed, err := ns.Create(ctx, 1, "file", KindFile, 0o600, 12, 34)
					if err != nil {
						b.Fatal(err)
					}
					seed.Size, seed.ModTime, seed.Chunks = int64(count)*4096, baseTime, make([]chunk.Ref, count)
					index := count / 2
					if layout == "full" {
						for i := range seed.Chunks {
							seed.Chunks[i] = refA
						}
					} else {
						for _, i := range []int{0, index, count - 1} {
							seed.Chunks[i] = refA
						}
					}
					for _, operation := range []string{"full-update-chunk", "indexed-update-chunk", "modify-attributes", "attrs-indexed"} {
						b.Run(operation, func(b *testing.B) {
							if err := ns.Update(ctx, seed); err != nil {
								b.Fatal(err)
							}
							if err := engine.Barrier(ctx); err != nil {
								b.Fatal(err)
							}
							wantRef, wantMode, wantTime := refA, seed.Mode, seed.ModTime
							b.ReportAllocs()
							b.ResetTimer()
							for i := 0; i < b.N; i++ {
								ref := refB
								if i&1 != 0 {
									ref = refA
								}
								stamp := baseTime.Add(time.Duration(i + 1))
								switch operation {
								case "full-update-chunk":
									// Include the caller's full manifest copy, matching
									// a core worker publishing one changed chunk.
									entry := seed
									entry.Chunks = append([]chunk.Ref(nil), seed.Chunks...)
									entry.Chunks[index], entry.ModTime = ref, stamp
									if err := ns.Update(ctx, entry); err != nil {
										b.Fatal(err)
									}
									wantRef = ref
								case "indexed-update-chunk":
									if _, err := ns.UpdateFileChunk(ctx, seed.Inode, FileChunkUpdate{Size: seed.Size, ModTime: stamp, Count: count, Index: index, Ref: ref}); err != nil {
										b.Fatal(err)
									}
									wantRef = ref
								case "modify-attributes":
									mode := uint32(0o640)
									if i&1 != 0 {
										mode = 0o600
									}
									if _, err := ns.Modify(ctx, seed.Inode, func(entry *Entry) error {
										entry.Mode, entry.ModTime = mode, stamp
										return nil
									}); err != nil {
										b.Fatal(err)
									}
									wantMode = mode
								case "attrs-indexed":
									mode := uint32(0o640)
									if i&1 != 0 {
										mode = 0o600
									}
									if _, err := ns.UpdateAttributes(ctx, seed.Inode, AttributeUpdate{Mode: &mode, ModTime: &stamp}); err != nil {
										b.Fatal(err)
									}
									wantMode = mode
								}
								wantTime = stamp
							}
							if err := engine.Barrier(ctx); err != nil {
								b.Fatal(err)
							}
							b.StopTimer()
							b.ReportMetric(float64(count), "manifest_refs")
							if err := engine.View(ctx, func(tx ReadTx) error {
								value, err := tx.Get([]byte(entriesBucket), inodeKey(seed.Inode))
								if err != nil {
									return err
								}
								entry, err := decodeEntry(value)
								if err != nil {
									return err
								}
								if entry.Mode != wantMode || !entry.ModTime.Equal(wantTime) || entry.Size != seed.Size {
									return fmt.Errorf("persisted attributes differ: %+v", entry)
								}
								value, err = tx.Get([]byte(chunksBucket), chunkKey(seed.Inode, uint64(index)))
								if err != nil {
									return err
								}
								ref, err := decodeChunkRef(value)
								if err != nil {
									return err
								}
								if ref != wantRef {
									return fmt.Errorf("persisted reference differs: got=%+v want=%+v", ref, wantRef)
								}
								return nil
							}); err != nil {
								b.Fatal(err)
							}
						})
					}
				})
			}
		})
	}
}
