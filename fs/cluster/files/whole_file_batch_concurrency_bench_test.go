package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
)

// BenchmarkDirectWholeFileConcurrentWriteLanes extends the matched
// scalar/K=8 whole-file A/B to concurrent writers. Every writer runs its own
// sequence of distinct files through the same three-voter fixture (real bbolt
// authority/native/placement/meta and three backend.Local Data trees). Scalar
// files and K=8 batches assert the combined/durable_closed outcome, so a
// capability fallback cannot be measured as a batch. Fixture limits are raised
// to Data slots 128, lease capacity 4096 and Files MaxPlans 1024 so the matrix
// measures the lanes instead of the fixture's defaults; production defaults and
// the resulting 8-writer boundary are recorded in the 2026-12-08 matrix report.
// The 32-writer K=8 cell is opt-in (CPFS_WHOLEFILE_BENCH_OVERLOAD=1) because it
// exceeds the fixture's per-request budget and has no throughput claim.
// CPFS_WHOLEFILE_BENCH_DATA_CONCURRENCY optionally overrides the fixture Data
// operation slots (default 128, valid 1..4096) so a cell can be run at the
// production default 16 without changing production defaults.
//
// Setting CPFS_WHOLEFILE_BENCH_PRODUCTION_PLANS=1 keeps the Files plan budget
// at the production default (64) instead of raising it to 1024, so the
// 8-writer K=8 cell measures the production admission boundary rather than an
// enlarged fixture limit. That lane is recorded separately from the historical
// raised-budget matrix and is not a substitute for it.
// Setting CPFS_WHOLEFILE_BENCH_COALESCE=1 enables the opt-in scalar
// whole-file coalescer on the files=1 lane (window from
// CPFS_WHOLEFILE_BENCH_COALESCE_WINDOW, default 200µs, max 8). It makes the
// scalar lane drive the same K-file batch protocol without changing any
// durability boundary; files=8 is never coalesced.
// Setting CPFS_WHOLEFILE_BENCH_PRODUCT_RANGE=1 registers the production
// placement->namespace native range for both lanes. Adding
// CPFS_WHOLEFILE_BENCH_FUSED_RELEASE=1 additionally registers the mixed
// placement+namespace+writerlease pattern and injects FusedRelease, so the
// only difference between the two runs is whether the exact v3 release is
// carried in the final range. CPFS_WHOLEFILE_BENCH_FUSED_RELEASE_BATCH=1 adds
// FusedReleaseBatch so K>1 uses one v4 event instead of K v3 events. All are
// test-only and change no product default.
// Reported ns/file and files/s are aggregate control-plane numbers on one host;
// they are not an RPC or cross-host or formal performance qualification.
func BenchmarkDirectWholeFileConcurrentWriteLanes(b *testing.B) {
	root := os.Getenv("CPFS_WHOLEFILE_BENCH_ROOT")
	if root == "" {
		b.Skip("CPFS_WHOLEFILE_BENCH_ROOT must name an isolated disk root")
	}
	for _, writers := range []int{1, 2, 8, 32} {
		for _, k := range []int{1, 8} {
			b.Run(fmt.Sprintf("writers=%d-files=%d", writers, k), func(b *testing.B) {
				productionPlans := os.Getenv("CPFS_WHOLEFILE_BENCH_PRODUCTION_PLANS") == "1"
				productRange := os.Getenv("CPFS_WHOLEFILE_BENCH_PRODUCT_RANGE") == "1"
				fusedRelease := os.Getenv("CPFS_WHOLEFILE_BENCH_FUSED_RELEASE") == "1"
				fusedReleaseBatch := os.Getenv("CPFS_WHOLEFILE_BENCH_FUSED_RELEASE_BATCH") == "1"
				previousObjects, previousSlots := cdcConsensusDataVolumeObjects, cdcConsensusDataVolumeSlots
				if raw := os.Getenv("CPFS_WHOLEFILE_BENCH_DATA_SLOTS"); raw != "" {
					parsed, err := strconv.Atoi(raw)
					if err != nil || parsed < 1 || parsed > 4096 {
						b.Fatalf("invalid CPFS_WHOLEFILE_BENCH_DATA_SLOTS %q", raw)
					}
					cdcConsensusDataVolumeObjects = 64
					cdcConsensusDataVolumeSlots = parsed
					defer func() { cdcConsensusDataVolumeObjects, cdcConsensusDataVolumeSlots = previousObjects, previousSlots }()
				}
				previousPrime := prepareVolumePrime
				if os.Getenv("CPFS_WHOLEFILE_BENCH_PRIME_PREPARE") == "0" {
					prepareVolumePrime = func(context.Context, *clusterstore.Store, []clusterstore.PrepareVolumeRequest) error { return nil }
					defer func() { prepareVolumePrime = previousPrime }()
				}
				if fusedRelease && !productRange {
					b.Fatal("fused release benchmark requires CPFS_WHOLEFILE_BENCH_PRODUCT_RANGE=1")
				}
				if fusedReleaseBatch && !fusedRelease {
					b.Fatal("fused batch release benchmark requires CPFS_WHOLEFILE_BENCH_FUSED_RELEASE=1")
				}
				if writers*k >= 256 && os.Getenv("CPFS_WHOLEFILE_BENCH_OVERLOAD") != "1" {
					b.Skip("overloaded cell: set CPFS_WHOLEFILE_BENCH_OVERLOAD=1 to observe the recorded failure")
				}
				previousConcurrency := cdcConsensusDataConcurrency
				dataConcurrency := 128
				if raw := os.Getenv("CPFS_WHOLEFILE_BENCH_DATA_CONCURRENCY"); raw != "" {
					parsed, err := strconv.Atoi(raw)
					if err != nil || parsed < 1 || parsed > 4096 {
						b.Fatalf("invalid CPFS_WHOLEFILE_BENCH_DATA_CONCURRENCY %q", raw)
					}
					dataConcurrency = parsed
				}
				cdcConsensusDataConcurrency = dataConcurrency
				defer func() { cdcConsensusDataConcurrency = previousConcurrency }()
				previousLeases := cdcConsensusLeaseCapacity
				cdcConsensusLeaseCapacity = 4096
				defer func() { cdcConsensusLeaseCapacity = previousLeases }()
				previousPlans := cdcConsensusMaxPlans
				if productionPlans {
					cdcConsensusMaxPlans = 0
				} else {
					cdcConsensusMaxPlans = 1024
				}
				defer func() { cdcConsensusMaxPlans = previousPlans }()
				if writers*k >= 256 || productionPlans {
					previous := cdcConsensusFixtureTimeout
					cdcConsensusFixtureTimeout = 4 * time.Minute
					defer func() { cdcConsensusFixtureTimeout = previous }()
				}
				dir, err := os.MkdirTemp(root, fmt.Sprintf("writers-%d-files-%d-", writers, k))
				if err != nil {
					b.Fatalf("create isolated fixture root: %v", err)
				}
				b.Cleanup(func() { _ = os.RemoveAll(dir) })
				hooks := cdcConsensusNodeHooks{}
				if fusedRelease {
					hooks.AfterLeaseRegistration = func(id string, n *cdcConsensusNode) {
						if err := n.a.RegisterNativeRangeWALSuffix([]string{"placement", "namespace"}, writerlease.Domain); err != nil {
							b.Errorf("%s mixed range registration: %v", id, err)
						}
					}
				}
				var fixture *cdcConsensusFixture
				var generationIssuerCalls, generationIssuerGrants atomic.Int64
				fixture = newConsensusFixtureAtRootWithNativeRange(b, dir, true, false, true, true, true, productRange, hooks, func(cfg *ServerConfig) {
					if cdcConsensusMaxPlans > 0 {
						cfg.MaxPlans = cdcConsensusMaxPlans
					}
					if fusedRelease {
						cfg.FusedRelease = func(ctx context.Context, record writerlease.Record) ([]byte, bool) {
							if fixture == nil || fixture.nodes["a"] == nil || !fixture.nodes["a"].a.RelocatableReleaseReady(ctx) {
								return nil, false
							}
							payload, err := writerlease.RelocatableReleasePayload(record)
							if err != nil {
								return nil, false
							}
							return payload, true
						}
					}
					if fusedReleaseBatch {
						cfg.FusedReleaseBatch = func(ctx context.Context, records []writerlease.Record) ([]byte, bool) {
							if fixture == nil || fixture.nodes["a"] == nil || !fixture.nodes["a"].a.RelocatableReleaseBatchReady(ctx) {
								return nil, false
							}
							payload, err := writerlease.RelocatableReleaseBatchPayload(records)
							if err != nil {
								return nil, false
							}
							return payload, true
						}
					}
					if os.Getenv("CPFS_WHOLEFILE_BENCH_GENERATION_ISSUER") == "1" {
						cfg.IssueBatchAtGeneration = func(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
							generationIssuerCalls.Add(1)
							generationIssuerGrants.Add(int64(len(grants)))
							var leader *cdcConsensusNode
							for _, node := range fixture.nodes {
								if node.a.Status().Role == "leader" {
									leader = node
									break
								}
							}
							if leader == nil {
								return nil, errors.New("generation issuer has no leader")
							}
							if err := leader.a.ViewBarrier(ctx, func(cm.Status) error { return nil }); err != nil {
								return nil, err
							}
							credentials := make([]cluster.Credentials, len(grants))
							for index, grant := range grants {
								var err error
								credentials[index], err = cfg.Authority.Issue(principal, grant)
								if err != nil {
									return nil, err
								}
							}
							return credentials, nil
						}
						b.Logf("generation-bound issuer enabled (one ViewBarrier per issuer call)")
					}
				})
				f := fixture
				b.Logf("product-range=%t fused-release=%t fused-release-batch=%t", productRange, fusedRelease, fusedReleaseBatch)
				b.Logf("Data MaxConcurrent=%d", dataConcurrency)
				b.Logf("files MaxPlans=%d production-plans-lane=%t", f.files.server.cfg.MaxPlans, productionPlans)
				var leader *cdcConsensusNode
				for _, node := range f.nodes {
					if node.a.Status().Role == "leader" {
						leader = node
						break
					}
				}
				if leader == nil || leader.nativeNamespace == nil {
					b.Fatal("consensus fixture has no active native leader")
				}
				parentCount := 1
				if raw := os.Getenv("CPFS_WHOLEFILE_BENCH_PARENT_COUNT"); raw != "" {
					parsed, err := strconv.Atoi(raw)
					if err != nil || parsed < 1 || parsed > 64 {
						b.Fatalf("invalid CPFS_WHOLEFILE_BENCH_PARENT_COUNT %q", raw)
					}
					parentCount = parsed
				}
				parents := make([]uint64, parentCount)
				parents[0] = 1
				for index := 1; index < parentCount; index++ {
					entry, err := f.namespace.Create(f.ctx, 1, fmt.Sprintf("bench-parent-%02d", index), meta.KindDirectory, 0o755, 0, 0)
					if err != nil {
						b.Fatalf("create bench parent %d: %v", index, err)
					}
					parents[index] = entry.Inode
				}
				b.Logf("benchmark parents=%d", parentCount)
				client, _ := newWholeFileClient(b, f.files, false, nil)
				if os.Getenv("CPFS_WHOLEFILE_BENCH_DISABLE_MULTI_PARENT") == "1" {
					client.connectionMu.Lock()
					client.info.CreateWithLeaseMultiParentBatch = false
					client.connectionMu.Unlock()
					b.Logf("multi-parent capability disabled for A/B")
				}
				ctx := f.ctx
				if k == 1 {
					if raw := os.Getenv("CPFS_WHOLEFILE_BENCH_COALESCE"); raw != "" && raw != "0" {
						window := 200 * time.Microsecond
						if value := os.Getenv("CPFS_WHOLEFILE_BENCH_COALESCE_WINDOW"); value != "" {
							parsed, err := time.ParseDuration(value)
							if err != nil {
								b.Fatalf("coalesce window: %v", err)
							}
							window = parsed
						}
						if err := client.EnableWholeFileCoalescing(window, 8); err != nil {
							b.Fatalf("enable whole-file coalescing: %v", err)
						}
						b.Logf("scalar lane coalesces concurrent whole-file calls window=%s max=8", window)
					}
				}
				if k == 1 && !client.HasWholeFileClose() {
					b.Fatal("whole-file close capability unavailable")
				}
				if k > 1 && !client.HasWholeFileCloseBatch() {
					b.Fatal("whole-file close batch capability unavailable")
				}
				if os.Getenv("CPFS_WHOLEFILE_BENCH_GROUP_COMMIT") != "" {
					window := 250 * time.Microsecond
					if raw := os.Getenv("CPFS_WHOLEFILE_BENCH_GROUP_WINDOW"); raw != "" {
						parsed, err := time.ParseDuration(raw)
						if err != nil {
							b.Fatalf("group window: %v", err)
						}
						window = parsed
					}
					if err := leader.a.EnableGroupCommit(window, 32); err != nil {
						b.Fatalf("enable group commit: %v", err)
					}
					b.Logf("group commit enabled window=%s", window)
				}
				ops := b.N
				files := writers * ops * k
				if files > 100000 {
					b.Fatalf("matrix would create %d files, above the 100000 safety cap", files)
				}
				latencies := make([]time.Duration, writers*ops)
				lastInode := make([]uint64, writers)
				lastBody := make([][]byte, writers)
				var mu sync.Mutex
				var failures []error
				record := func(err error) {
					mu.Lock()
					failures = append(failures, err)
					mu.Unlock()
				}
				commitsBefore, syncsBefore := leader.nativeNamespace.CommitCount(), leader.nativeNamespace.syncs.Load()
				proposalsBefore, entriesBefore := leader.a.ProposalCount()
				leaderID := leader.a.Status().NodeID
				cutBefore, err := f.cut(leader)
				if err != nil {
					b.Fatalf("pre-benchmark transaction cut: %v", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				start := time.Now()
				var wg sync.WaitGroup
				for w := 0; w < writers; w++ {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						for i := 0; i < ops; i++ {
							started := time.Now()
							if k == 1 {
								body := bytes.Repeat([]byte("x"), 4096)
								copy(body, fmt.Sprintf("w-%02d-scalar-%07d", w, i))
								result, err := client.CreateDataWriteClose(ctx, parents[w%len(parents)], fmt.Sprintf("w-%02d-scalar-%07d.bin", w, i), body)
								if err != nil {
									record(fmt.Errorf("writer %d scalar %d: %w", w, i, err))
									return
								}
								if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
									record(fmt.Errorf("writer %d scalar %d not durably closed: %+v", w, i, result))
									return
								}
								lastInode[w] = result.Entry.Inode
								lastBody[w] = body
								latencies[w*ops+i] = time.Since(started)
								continue
							}
							items := make([]WholeFileWriteItem, k)
							for j := range items {
								itemBody := bytes.Repeat([]byte("x"), 4096)
								copy(itemBody, fmt.Sprintf("w-%02d-batch-%07d-%07d", w, i, j))
								items[j] = WholeFileWriteItem{Name: fmt.Sprintf("w-%02d-batch-%07d-%07d.bin", w, i, j), Body: itemBody}
							}
							results, err := client.CreateDataWriteCloseBatch(ctx, 1, items)
							if err != nil {
								record(fmt.Errorf("writer %d batch %d: %w", w, i, err))
								return
							}
							if len(results) != k {
								record(fmt.Errorf("writer %d batch %d returned %d results, want %d", w, i, len(results), k))
								return
							}
							for j, result := range results {
								if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
									record(fmt.Errorf("writer %d batch %d/%d not durably closed: %+v", w, i, j, result))
									return
								}
							}
							lastInode[w] = results[len(results)-1].Entry.Inode
							lastBody[w] = items[len(items)-1].Body
							latencies[w*ops+i] = time.Duration(int64(time.Since(started)) / int64(k))
						}
					}(w)
				}
				wg.Wait()
				elapsed := time.Since(start)
				b.StopTimer()
				if len(failures) != 0 {
					b.Fatalf("%d whole-file lanes failed, first: %v", len(failures), failures[0])
				}
				sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
				p50 := latencies[(len(latencies)-1)/2]
				p99 := latencies[len(latencies)-1-(len(latencies)-1)/100]
				commits := leader.nativeNamespace.CommitCount() - commitsBefore
				syncs := leader.nativeNamespace.syncs.Load() - syncsBefore
				cutAfter, err := f.cut(leader)
				if err != nil {
					b.Fatalf("post-benchmark transaction cut: %v", err)
				}
				b.ReportMetric(float64(elapsed.Nanoseconds())/float64(files), "ns/file")
				b.ReportMetric(float64(files)/elapsed.Seconds(), "files/s")
				b.ReportMetric(float64(commits)/float64(files), "meta-commits/file")
				b.ReportMetric(float64(syncs)/float64(files), "meta-syncs/file")
				b.ReportMetric(float64(cutAfter.native[leaderID]-cutBefore.native[leaderID])/float64(files), "placement-tx/file")
				b.ReportMetric(float64(cutAfter.authority[leaderID]-cutBefore.authority[leaderID])/float64(files), "authority-tx/file")
				b.ReportMetric(float64(cutAfter.raft-cutBefore.raft)/float64(files), "raft-tx/file")
				b.ReportMetric(float64(cutAfter.namespaceNative[leaderID]-cutBefore.namespaceNative[leaderID])/float64(files), "ns-tx/file")
				b.ReportMetric(float64(p50.Nanoseconds()), "p50-ns")
				b.ReportMetric(float64(p99.Nanoseconds()), "p99-ns")
				proposalCalls, proposalEntries := leader.a.ProposalCount()
				b.ReportMetric(float64(proposalCalls-proposalsBefore)/float64(files), "proposals/file")
				b.ReportMetric(float64(proposalEntries-entriesBefore)/float64(files), "entries/file")
				if generationIssuerCalls.Load() != 0 {
					b.ReportMetric(float64(generationIssuerCalls.Load())/float64(writers*ops), "issuer-calls/op")
					b.ReportMetric(float64(generationIssuerGrants.Load())/float64(writers*ops), "issuer-grants/op")
				}
				if commits == 0 {
					b.Fatal("leader native engine reported no commits")
				}
				// Read back one file from every writer so a lost lane cannot hide
				// behind aggregate counters.
				for w := 0; w < writers; w++ {
					opened, err := client.OpenData(ctx, lastInode[w])
					if err != nil {
						b.Fatalf("open writer %d inode %d: %v", w, lastInode[w], err)
					}
					want := lastBody[w]
					got := make([]byte, len(want))
					n, err := opened.ReadAt(ctx, got, 0)
					if err != nil || n != len(want) || !bytes.Equal(got, want) {
						b.Fatalf("writer %d readback inode %d n=%d err=%v equal=%t", w, lastInode[w], n, err, bytes.Equal(got, want))
					}
				}
			})
		}
	}
}
