package meta

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkNativeReplay measures ReadAt, validation, payload decoding and AVL
// construction from one existing WAL. Fixture creation and final model checks
// are outside timing. It has no Engine goroutines, Open/Close fsync, Namespace
// loading or FUSE operations, and makes no cold-page-cache/durability claim.
// This file compiles unchanged against the functional replay baseline.
func BenchmarkNativeReplay(b *testing.B) {
	for _, shape := range []string{"sorted-checkpoint", "shuffled-checkpoint", "repeated-mixed-wal"} {
		b.Run(shape, func(b *testing.B) {
			data, want := nativeReplayBenchFixture(b, shape)
			directory := b.TempDir()
			if parent := os.Getenv("COMPACTFS_META_BENCH_ROOT"); parent != "" {
				info, err := os.Stat(parent)
				if !filepath.IsAbs(parent) || err != nil || !info.IsDir() {
					b.Fatal("COMPACTFS_META_BENCH_ROOT must be an absolute existing directory")
				}
				directory, err = os.MkdirTemp(parent, "compactfs-native-replay-bench-")
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = os.RemoveAll(directory) })
			}
			path := filepath.Join(directory, nativeFileName)
			if err := os.WriteFile(path, data, 0600); err != nil {
				b.Fatal(err)
			}
			file, err := os.OpenFile(path, os.O_RDWR, 0600)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = file.Close() })
			var root *nativeNode
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				root, _, err = nativeReplay(file)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			count := 0
			it := nativeSeek(root, "")
			for node := it.next(); node != nil; node = it.next() {
				value, exists := want[node.key]
				if !exists || string(node.value) != value {
					b.Fatal("replay result differs from fixture", node.key)
				}
				count++
			}
			if count != len(want) {
				b.Fatal("replay lost keys", count, len(want))
			}
		})
	}
}

func nativeReplayBenchFixture(b *testing.B, shape string) ([]byte, map[string]string) {
	b.Helper()
	data := nativeHeader(nativeHeaderSize, 0)
	want := make(map[string]string)
	var seq uint64
	var ops []nativeMutation
	flush := func() {
		if len(ops) == 0 {
			return
		}
		seq++
		frame, err := nativeEncodeFrame(seq, ops)
		if err != nil {
			b.Fatal(err)
		}
		data = append(data, frame...)
		ops = ops[:0]
	}
	appendOp := func(index int, value []byte, remove bool) {
		key, err := nativeKey([]byte("replay-benchmark"), []byte(fmt.Sprintf("k%06d", index)))
		if err != nil {
			b.Fatal(err)
		}
		ops = append(ops, nativeMutation{key: key, value: value, remove: remove})
		if remove {
			delete(want, key)
		} else {
			want[key] = string(value)
		}
		if len(ops) == 256 {
			flush()
		}
	}
	value := bytes.Repeat([]byte{0x5a}, 64)
	if shape == "repeated-mixed-wal" {
		for i := 0; i < 4096; i++ {
			appendOp(i, value, false)
		}
		flush()
		copy(data, nativeHeader(uint64(len(data)), seq))
		rng := rand.New(rand.NewSource(20261113))
		for i := 0; i < 100_000; i++ {
			remove := i%3 == 0
			var replacement []byte
			if !remove {
				replacement = value
			}
			appendOp(rng.Intn(4096), replacement, remove)
		}
		flush()
	} else {
		order := make([]int, 100_000)
		for i := range order {
			order[i] = i
		}
		if shape == "shuffled-checkpoint" {
			rand.New(rand.NewSource(20261113)).Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		}
		for _, index := range order {
			appendOp(index, value, false)
		}
		flush()
		copy(data, nativeHeader(uint64(len(data)), seq))
	}
	return data, want
}
