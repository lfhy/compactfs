package files

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
)

type observedRPCs struct {
	mu     sync.Mutex
	counts map[string]uint64
}

func (o *observedRPCs) add(method string) {
	o.mu.Lock()
	o.counts[method]++
	o.mu.Unlock()
}

func (o *observedRPCs) snapshot() map[string]uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	result := make(map[string]uint64, len(o.counts))
	for method, count := range o.counts {
		result[method] = count
	}
	return result
}

func observeDirectRPCs(t *testing.T, f *directFixture) *observedRPCs {
	t.Helper()
	ctx := context.Background()
	clientConfig, peerConfig := f.client.config, f.peer.config
	if err := f.client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.peer.Close(); err != nil {
		t.Fatal(err)
	}
	old := f.server.rpc
	observed := &observedRPCs{counts: make(map[string]uint64)}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID:       f.server.cfg.ClusterID,
		NodeID:          f.server.cfg.NodeID,
		Keys:            f.server.cfg.Keys,
		Authenticate:    f.server.cfg.Authenticate,
		MaxMessageBytes: controlMessageBytes,
		MaxInflight:     64,
		Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			observed.add(method)
			return f.server.handle(ctx, p, method, raw)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.server.rpc = rpc
	if err := old.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if f.client, err = Dial(ctx, clientConfig); err != nil {
		t.Fatal(err)
	}
	if f.peer, err = Dial(ctx, peerConfig); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = f.client.Close()
		_ = f.peer.Close()
	})
	return observed
}

func TestProbeBeforePrepareOnlySkipsFixedRawLeaf(t *testing.T) {
	for _, test := range []struct {
		name  string
		codec string
		spans int
		want  bool
	}{
		{name: "cpu raw one leaf", codec: "raw", spans: 1, want: false},
		{name: "fpga raw keeps hardware lookahead", codec: "fpga-raw", spans: 1, want: true},
		{name: "compressed", codec: "gzip", spans: 1, want: true},
		{name: "raw cdc", codec: "raw", spans: 2, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := probeBeforePrepare(test.codec, test.spans); got != test.want {
				t.Fatalf("probeBeforePrepare(%q, %d) = %t, want %t", test.codec, test.spans, got, test.want)
			}
		})
	}
}

func TestDirectFixedRawDedupUsesPrepareCanonicalRef(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	observed := observeDirectRPCs(t, f)
	ctx := context.Background()
	beforeRPCs := observed.snapshot()
	first, err := f.client.CreateData(ctx, 1, "raw-first", 0600)
	if err != nil {
		t.Fatal(err)
	}
	raw := volumeDedupPayload(4 << 10)
	if n, err := first.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
		t.Fatalf("first raw write n=%d err=%v", n, err)
	}
	afterRPCs := observed.snapshot()
	if got := afterRPCs["direct.lookup"] - beforeRPCs["direct.lookup"]; got != 0 {
		t.Fatalf("fresh fixed raw write issued %d direct.lookup calls", got)
	}
	if got := afterRPCs["direct.begin_prepare"] - beforeRPCs["direct.begin_prepare"]; got != 1 {
		t.Fatalf("fresh fixed raw write issued %d direct.begin_prepare calls, want 1", got)
	}
	if got := afterRPCs["direct.publish_commit"] - beforeRPCs["direct.publish_commit"]; got != 1 {
		t.Fatalf("fresh fixed raw write issued %d direct.publish_commit calls, want 1", got)
	}
	for _, method := range []string{"direct.begin", "direct.prepare", "direct.publish", "direct.commit"} {
		if got := afterRPCs[method] - beforeRPCs[method]; got != 0 {
			t.Fatalf("fresh fixed raw write issued %d %s calls, want 0", got, method)
		}
	}
	firstRefs := volumeFileReferences(t, f, first.Inode())
	before := volumeMeasureStorage(t, f)
	requests := volumeCountDataRequests(t, f.peer)
	beforeRPCs = observed.snapshot()
	second, err := f.peer.CreateData(ctx, 1, "raw-second", 0600)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := second.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
		t.Fatalf("deduplicated raw write n=%d err=%v", n, err)
	}
	afterRPCs = observed.snapshot()
	if got := afterRPCs["direct.lookup"] - beforeRPCs["direct.lookup"]; got != 0 {
		t.Fatalf("deduplicated fixed raw write issued %d direct.lookup calls", got)
	}
	if got := afterRPCs["direct.begin_prepare"] - beforeRPCs["direct.begin_prepare"]; got != 1 {
		t.Fatalf("deduplicated fixed raw write issued %d direct.begin_prepare calls, want 1", got)
	}
	if got := afterRPCs["direct.publish"] - beforeRPCs["direct.publish"]; got != 0 {
		t.Fatalf("deduplicated fixed raw write issued %d direct.publish calls, want 0", got)
	}
	if got := afterRPCs["direct.publish_commit"] - beforeRPCs["direct.publish_commit"]; got != 0 {
		t.Fatalf("deduplicated fixed raw write issued %d direct.publish_commit calls, want 0", got)
	}
	if got := afterRPCs["direct.commit"] - beforeRPCs["direct.commit"]; got != 1 {
		t.Fatalf("deduplicated fixed raw write issued %d direct.commit calls, want 1", got)
	}
	if requests.puts.Load() != 0 || requests.gets.Load() != 0 {
		t.Fatalf("deduplicated raw write transferred data: PUT=%d GET=%d", requests.puts.Load(), requests.gets.Load())
	}
	if refs := volumeFileReferences(t, f, second.Inode()); !reflect.DeepEqual(refs, firstRefs) {
		t.Fatalf("deduplicated raw write changed canonical refs: first=%+v second=%+v", firstRefs, refs)
	}
	if after := volumeMeasureStorage(t, f); after != before {
		t.Fatalf("deduplicated raw write increased storage: before=%+v after=%+v", before, after)
	}
	volumeReadback(t, ctx, f.peer, first.Inode(), raw)
	volumeReadback(t, ctx, f.client, second.Inode(), raw)
	if err := first.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// The pre-probe only removes a lookup for one fixed CPU-raw leaf. All writes
// remain complete RF3 direct commits; the benchmark keeps traversal, encoding,
// publication and metadata durability in the timed path.
func BenchmarkDirectFixedRawWriteMiss(b *testing.B) {
	benchmarkDirectFixedRawWrite(b, []int{1 << 10, 4 << 10}, func(tb testing.TB) *directFixture { return newDirectFixture(tb, false, "raw") })
}

// BenchmarkDirectFixedRawWriteMissDisk is the same control plane with every
// Data replica on a real local directory (create, fsync, rename, directory
// fsync). Subtracting the in-memory variant in the same host window is the only
// supported way to size the durability share of a direct write; it is not a
// three-host or power-loss measurement.
func BenchmarkDirectFixedRawWriteMissDisk(b *testing.B) {
	root := os.Getenv("CPFS_DIRECT_DISK_ROOT")
	if root == "" {
		b.Skip("set CPFS_DIRECT_DISK_ROOT to an isolated directory on the intended data disk")
	}
	benchmarkDirectFixedRawWrite(b, []int{4 << 10}, func(tb testing.TB) *directFixture { return newDirectDiskFixture(tb, root, false, "raw") })
}

func benchmarkDirectFixedRawWrite(b *testing.B, sizes []int, fixture func(testing.TB) *directFixture) {
	for _, size := range sizes {
		b.Run(fmt.Sprintf("bytes=%d", size), func(b *testing.B) {
			f := fixture(b)
			ctx := context.Background()
			file, err := f.client.CreateData(ctx, 1, "raw-write-miss", 0600)
			if err != nil {
				b.Fatal(err)
			}
			chunkSize := int64(f.client.ChunkSize())
			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i*31 + 7)
			}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				binary.LittleEndian.PutUint64(payload, uint64(i+1))
				if _, err := file.WriteAt(ctx, payload, int64(i)*chunkSize); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			got := make([]byte, size)
			if n, err := file.ReadAt(ctx, got, int64(b.N-1)*chunkSize); err != nil || n != size || !bytes.Equal(got, payload) {
				b.Fatalf("last write readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, payload))
			}
			if err := file.Sync(ctx, true); err != nil {
				b.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				b.Fatal(err)
			}
		})
	}
}

// BenchmarkDirectConcurrentRawWriteMiss measures the bbolt control plane with
// 1, 8 and 32 independent writers in one Meta process. Every writer owns one
// fixed/raw file and performs b.N sequential 4 KiB writes at successive 64 KiB
// chunk offsets, so each write is a chunk miss. Data replicas are in-memory;
// meta.db and index.db are real bbolt files under TMPDIR. Aggregate ns/write
// and p50/p99 are reported per individual write, not per benchmark round.
//
// Run with -test.run '^$' -test.bench 'BenchmarkDirectConcurrentRawWriteMiss'
// -test.benchtime=25x under strace to count fdatasync per writer count. This is
// same-host, same-process control-plane evidence for commit merging; it is not
// an RPC, cross-process, RF3-disk, cross-host or formal performance result.
func BenchmarkDirectConcurrentRawWriteMiss(b *testing.B) {
	for _, writers := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			f := newDirectFixture(b, false, "raw")
			ctx := context.Background()
			chunkSize := int64(f.client.ChunkSize())
			const payloadSize = 4 << 10
			files := make([]core.DataFile, writers)
			for w := 0; w < writers; w++ {
				file, err := f.client.CreateData(ctx, 1, fmt.Sprintf("concurrent-write-%d", w), 0600)
				if err != nil {
					b.Fatalf("create writer %d: %v", w, err)
				}
				files[w] = file
			}
			ops := b.N
			totalWrites := writers * ops
			latencies := make([]time.Duration, totalWrites)
			var mu sync.Mutex
			var failures []error
			record := func(err error) {
				mu.Lock()
				failures = append(failures, err)
				mu.Unlock()
			}
			b.ReportAllocs()
			b.ResetTimer()
			start := time.Now()
			var wg sync.WaitGroup
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					payload := make([]byte, payloadSize)
					for i := 0; i < ops; i++ {
						binary.LittleEndian.PutUint64(payload, uint64(w*1_000_000+i+1))
						started := time.Now()
						if _, err := files[w].WriteAt(ctx, payload, int64(i)*chunkSize); err != nil {
							record(fmt.Errorf("writer %d write %d: %w", w, i, err))
							return
						}
						latencies[w*ops+i] = time.Since(started)
					}
				}(w)
			}
			wg.Wait()
			elapsed := time.Since(start)
			b.StopTimer()
			if len(failures) != 0 {
				b.Fatalf("%d concurrent writes failed, first: %v", len(failures), failures[0])
			}
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			p50 := latencies[(len(latencies)-1)/2]
			p99 := latencies[len(latencies)-1-(len(latencies)-1)/100]
			b.ReportMetric(float64(elapsed.Nanoseconds())/float64(totalWrites), "ns/write")
			b.ReportMetric(float64(totalWrites)/elapsed.Seconds(), "writes/s")
			b.ReportMetric(float64(p50.Nanoseconds()), "p50-ns")
			b.ReportMetric(float64(p99.Nanoseconds()), "p99-ns")
			got := make([]byte, payloadSize)
			for w := 0; w < writers; w++ {
				want := make([]byte, payloadSize)
				binary.LittleEndian.PutUint64(want, uint64(w*1_000_000+ops))
				if n, err := files[w].ReadAt(ctx, got, int64(ops-1)*chunkSize); err != nil || n != payloadSize || !bytes.Equal(got, want) {
					b.Fatalf("writer %d last readback n=%d err=%v equal=%t", w, n, err, bytes.Equal(got, want))
				}
				if err := files[w].Close(ctx); err != nil {
					b.Fatalf("writer %d close: %v", w, err)
				}
			}
		})
	}
}
