package clusterfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

// BenchmarkFileTransfer compares the same persistent Local+bbolt core directly
// and through actual HTTP/WebSocket connections. Data is seeded incompressible
// raw, windows are 4 MiB, staging is disabled, one operation is in flight, and reads are warm.
// write_backend confirms each operation; write_return measures buffer admission
// and reports the final backend drain separately. No result is an RF3 result.
func BenchmarkFileTransfer(b *testing.B) {
	for _, size := range []int{128 << 10, 4 << 20} {
		for _, remote := range []bool{false, true} {
			for _, operation := range []string{"write_return", "write_backend", "read_warm"} {
				name := fmt.Sprintf("bytes=%d/remote=%t/%s", size, remote, operation)
				b.Run(name, func(b *testing.B) {
					root, err := os.MkdirTemp("/data1", "compactfs-clusterfs-bench-")
					if err != nil {
						b.Skipf("isolated /data1 benchmark directory unavailable: %v", err)
					}
					b.Cleanup(func() { _ = os.RemoveAll(root) })
					fixture := newIntegrationFixture(b, root, false, 4<<20)
					var access core.Access = fixture.storage
					if remote {
						access = fixture.dial("writer", nil)
					}
					ctx := context.Background()
					file, err := access.CreateData(ctx, 1, "throughput", 0)
					if err != nil {
						b.Fatal(err)
					}
					payload := make([]byte, size)
					_, _ = rand.New(rand.NewSource(12345)).Read(payload)
					if _, err := file.WriteAt(ctx, payload, 0); err != nil {
						b.Fatal(err)
					}
					if err := file.Sync(ctx, true); err != nil {
						b.Fatal(err)
					}
					got := make([]byte, size)
					if _, err := file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, payload) {
						b.Fatalf("initial readback: %v", err)
					}
					b.SetBytes(int64(size))
					b.ReportAllocs()
					b.ResetTimer()
					for i := range b.N {
						if operation == "read_warm" {
							if _, err := file.ReadAt(ctx, got, 0); err != nil {
								b.Fatal(err)
							}
							continue
						}
						// Prevent content-address deduplication from hiding writes.
						binary.LittleEndian.PutUint64(payload, uint64(i+1))
						if _, err := file.WriteAt(ctx, payload, 0); err != nil {
							b.Fatal(err)
						}
						if operation == "write_backend" {
							if err := file.Sync(ctx, true); err != nil {
								b.Fatal(err)
							}
						}
					}
					b.StopTimer()
					drainStart := time.Now()
					if err := file.Sync(ctx, true); err != nil {
						b.Fatal(err)
					}
					b.ReportMetric(float64(time.Since(drainStart).Nanoseconds())/1e6, "drain_ms")
					if _, err := file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, payload) {
						b.Fatalf("final complete readback: %v", err)
					}
					if err := file.Close(ctx); err != nil {
						b.Fatal(err)
					}
				})
			}
		}
	}
}
