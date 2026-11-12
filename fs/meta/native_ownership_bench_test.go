package meta

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"
)

// These CPU/allocation controls have no disk or fsync measurement. Both old and
// new engines can compile this file unchanged. The 100k immutable fixture is
// built before timing and each sample starts from that identical captured root.
func nativeOwnershipBenchSeed() *nativeNode {
	var root *nativeNode
	var key [8]byte
	var value [64]byte
	for i := 0; i < 100_000; i++ {
		binary.BigEndian.PutUint64(key[:], uint64(i))
		encoded, _ := nativeKey([]byte("ownership-benchmark"), key[:])
		root = nativePut(root, encoded, value[:])
	}
	return root
}
func nativeOwnershipBenchKeys(shape string, count int) [][]byte {
	keys := make([][]byte, count)
	rng := rand.New(rand.NewSource(20261113))
	for i := range keys {
		index := 50_000 + i
		switch shape {
		case "random":
			index = rng.Intn(100_000)
		case "repeated":
			index = 50_000
		}
		keys[i] = make([]byte, 8)
		binary.BigEndian.PutUint64(keys[i], uint64(index))
	}
	return keys
}

// BenchmarkNativeTransactionNodes measures one callback containing 1/4/8/16/32/256 Put
// or Delete operations. It is distinct from a group of single-Put callbacks.
// The delete shape removes neighboring existing keys, starting from the seeded
// snapshot again for every transaction, so this is not an empty-tree benchmark.
func BenchmarkNativeTransactionNodes(b *testing.B) {
	root := nativeOwnershipBenchSeed()
	for _, count := range []int{1, 4, 8, 16, 32, 256} {
		for _, shape := range []string{"near", "random", "repeated", "delete"} {
			b.Run(fmt.Sprintf("keys-%d/%s", count, shape), func(b *testing.B) {
				keys := nativeOwnershipBenchKeys(shape, count)
				bucket := []byte("ownership-benchmark")
				ctx := context.Background()
				value := make([]byte, 64)
				var final *nativeNode
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					tx := &nativeWriteTx{nativeReadTx: nativeReadTx{root: root, ctx: ctx}, bytes: 4}
					for _, key := range keys {
						var err error
						if shape == "delete" {
							err = tx.Delete(bucket, key)
						} else {
							err = tx.Put(bucket, key, value)
						}
						if err != nil {
							b.Fatal(err)
						}
					}
					final = tx.root
				}
				b.StopTimer()
				b.ReportMetric(float64(count), "keys/op")
				for _, key := range keys {
					encoded, _ := nativeKey(bucket, key)
					got, ok := nativeGet(final, encoded)
					if shape == "delete" {
						if ok {
							b.Fatal("deleted benchmark key survived")
						}
					} else if !ok || len(got) != 64 {
						b.Fatal("benchmark update missing")
					}
				}
			})
		}
	}
}

type nativeOwnershipBenchFile struct {
	bytes  uint64
	writes uint64
}

func (f *nativeOwnershipBenchFile) Write(p []byte) (int, error) {
	f.bytes += uint64(len(p))
	f.writes++
	return len(p), nil
}
func (*nativeOwnershipBenchFile) Sync() error  { return nil }
func (*nativeOwnershipBenchFile) Close() error { return nil }

// BenchmarkNativePrepareBatch256 commits exactly 256 async callbacks with one
// Put each against a 100k-key tree, bypassing the admission timer/queue only.
// It includes the real callback preparation, WAL encoding, locks and RAM root
// publication. Write goes to a discard counter; it excludes disk, fsync, FUSE
// and queue-admission latency. ns/op and allocs/op are per 256-callback batch;
// ns/callback additionally normalizes the same sample, not a separate run.
func BenchmarkNativePrepareBatch256(b *testing.B) {
	seed := nativeOwnershipBenchSeed()
	for _, shape := range []string{"near", "random", "repeated"} {
		b.Run(shape, func(b *testing.B) {
			keys := nativeOwnershipBenchKeys(shape, 256)
			bucket := []byte("ownership-benchmark")
			value := make([]byte, 64)
			ctx := context.Background()
			updates := make([]*nativeUpdate, 256)
			for i, key := range keys {
				updates[i] = &nativeUpdate{ctx: ctx, async: true, fn: func(tx Tx) error { return tx.Put(bucket, key, value) }}
			}
			file := &nativeOwnershipBenchFile{}
			e := &NativeEngine{file: file, root: seed, frameBudget: nativeMaxPayload, policy: SyncInterval}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				e.pending.Add(256)
				e.commitUpdates(updates)
			}
			b.StopTimer()
			if e.failure != nil || e.pending.Load() != 0 || file.writes != uint64(b.N) {
				b.Fatal("benchmark did not commit one complete frame per batch", e.failure, e.pending.Load(), file.writes)
			}
			b.ReportMetric(256, "callbacks/op")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*256), "ns/callback")
			b.ReportMetric(float64(file.bytes)/float64(b.N), "wal-bytes/op")
			for _, key := range keys {
				encoded, _ := nativeKey(bucket, key)
				if got, ok := nativeGet(e.root, encoded); !ok || len(got) != 64 {
					b.Fatal("committed key missing")
				}
			}
		})
	}
}
