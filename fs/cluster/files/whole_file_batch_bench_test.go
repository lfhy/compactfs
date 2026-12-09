package files

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

// BenchmarkDirectWholeFileWriteLanes compares the scalar whole-file close
// request with the K=8 batch publication on the same three-voter fixture. Both
// lanes create new fixed/raw files, write one unique 4 KiB payload and confirm
// durable close; the batch lane shares one ordered placement+namespace range
// across K objects. Reported ns/file and files/s include the shared fixture's
// real backend.Local Data trees and its in-process Raft links, so they are
// same-host control-plane numbers, not a cross-host or formal qualification.
func BenchmarkDirectWholeFileWriteLanes(b *testing.B) {
	root := os.Getenv("CPFS_WHOLEFILE_BENCH_ROOT")
	if root == "" {
		b.Skip("CPFS_WHOLEFILE_BENCH_ROOT must name an isolated disk root")
	}
	for _, k := range []int{1, 8} {
		b.Run(fmt.Sprintf("files=%d", k), func(b *testing.B) {
			dir, err := os.MkdirTemp(root, fmt.Sprintf("files-%d-", k))
			if err != nil {
				b.Fatalf("create isolated fixture root: %v", err)
			}
			b.Cleanup(func() { _ = os.RemoveAll(dir) })
			// Production always registers placement's explicit native batch
			// edge. Set the env to 0 only to reproduce the scalar native-apply
			// control that the original attribution mistook for product.
			nativeBatch := os.Getenv("CPFS_WHOLEFILE_BENCH_NATIVE_BATCH") != "0"
			// Production placement geometry: 64 objects and 64 hash slots. The
			// defaults preserve the historical single-slot fixture; this lane
			// opts in so cold volume allocation is not hidden by one slot.
			previousObjects, previousSlots := cdcConsensusDataVolumeObjects, cdcConsensusDataVolumeSlots
			previousPrime := prepareVolumePrime
			if os.Getenv("CPFS_WHOLEFILE_BENCH_PRIME_PREPARE") == "0" {
				prepareVolumePrime = func(context.Context, *clusterstore.Store, []clusterstore.PrepareVolumeRequest) error { return nil }
				defer func() { prepareVolumePrime = previousPrime }()
			}
			if raw := os.Getenv("CPFS_WHOLEFILE_BENCH_DATA_SLOTS"); raw != "" {
				slots, err := strconv.Atoi(raw)
				if err != nil || slots < 1 || slots > 4096 {
					b.Fatalf("invalid CPFS_WHOLEFILE_BENCH_DATA_SLOTS %q", raw)
				}
				cdcConsensusDataVolumeSlots = slots
				cdcConsensusDataVolumeObjects = 64
				defer func() { cdcConsensusDataVolumeObjects, cdcConsensusDataVolumeSlots = previousObjects, previousSlots }()
			}
			f := newConsensusFixtureAtRoot(b, dir, true, false, true, true, nativeBatch, cdcConsensusNodeHooks{}, nil)
			var leader *cdcConsensusNode
			var leaderID string
			for _, node := range f.nodes {
				if node.a.Status().Role == "leader" {
					leader, leaderID = node, node.a.Status().NodeID
					break
				}
			}
			if leader == nil || leader.nativeNamespace == nil {
				b.Fatal("consensus fixture has no active native leader")
			}
			client, _ := newWholeFileClient(b, f.files, false, nil)
			ctx := f.ctx
			if k == 1 && !client.HasWholeFileClose() {
				b.Fatal("whole-file close capability unavailable")
			}
			if k > 1 && !client.HasWholeFileCloseBatch() {
				b.Fatal("whole-file close batch capability unavailable")
			}
			b.ReportAllocs()
			var last WholeFileCloseResult
			var lastBody []byte
			commitsBefore, syncsBefore := leader.nativeNamespace.CommitCount(), leader.nativeNamespace.syncs.Load()
			proposalsBefore, proposalEntriesBefore := leader.a.ProposalCount()
			batchesBefore, appliesBefore := leader.nativeBatches.Load(), leader.nativeApplies.Load()
			cutBefore, err := f.cut(leader)
			if err != nil {
				b.Fatalf("pre-benchmark transaction cut: %v", err)
			}
			start := time.Now()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				body := bytes.Repeat([]byte("x"), 4096)
				copy(body, fmt.Sprintf("lane-%07d", i))
				if k == 1 {
					result, err := client.CreateDataWriteClose(ctx, 1, fmt.Sprintf("whole-scalar-%d.bin", i), body)
					if err != nil {
						b.Fatalf("scalar whole-file write %d: %v", i, err)
					}
					if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
						b.Fatalf("scalar whole-file write %d not durably closed: %+v", i, result)
					}
					last = result
					lastBody = body
					continue
				}
				items := make([]WholeFileWriteItem, k)
				for j := range items {
					itemBody := bytes.Repeat([]byte("x"), 4096)
					copy(itemBody, fmt.Sprintf("batch-%07d-%07d", i, j))
					items[j] = WholeFileWriteItem{Name: fmt.Sprintf("whole-batch-%d-%d.bin", i, j), Body: itemBody}
				}
				results, err := client.CreateDataWriteCloseBatch(ctx, 1, items)
				if err != nil {
					b.Fatalf("batch whole-file write %d: %v", i, err)
				}
				if len(results) != k {
					b.Fatalf("batch whole-file write %d returned %d results, want %d", i, len(results), k)
				}
				for j, result := range results {
					if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined {
						b.Fatalf("batch whole-file write %d/%d not durably closed: %+v", i, j, result)
					}
				}
				last = results[len(results)-1]
				lastBody = items[len(items)-1].Body
			}
			b.StopTimer()
			elapsed := time.Since(start)
			files := b.N * k
			commits := leader.nativeNamespace.CommitCount() - commitsBefore
			syncs := leader.nativeNamespace.syncs.Load() - syncsBefore
			cutAfter, err := f.cut(leader)
			if err != nil {
				b.Fatalf("post-benchmark transaction cut: %v", err)
			}
			placementTx := cutAfter.native[leaderID] - cutBefore.native[leaderID]
			authorityTx := cutAfter.authority[leaderID] - cutBefore.authority[leaderID]
			raftTx := cutAfter.raft - cutBefore.raft
			namespaceTx := cutAfter.namespaceNative[leaderID] - cutBefore.namespaceNative[leaderID]
			b.ReportMetric(float64(elapsed.Nanoseconds())/float64(files), "ns/file")
			b.ReportMetric(float64(files)/elapsed.Seconds(), "files/s")
			b.ReportMetric(float64(commits)/float64(files), "meta-commits/file")
			b.ReportMetric(float64(syncs)/float64(files), "meta-syncs/file")
			b.ReportMetric(float64(placementTx)/float64(files), "placement-tx/file")
			b.ReportMetric(float64(authorityTx)/float64(files), "authority-tx/file")
			b.ReportMetric(float64(raftTx)/float64(files), "raft-tx/file")
			b.ReportMetric(float64(namespaceTx)/float64(files), "ns-tx/file")
			b.ReportMetric(float64(leader.nativeBatches.Load()-batchesBefore)/float64(files), "placement-batches/file")
			b.ReportMetric(float64(leader.nativeApplies.Load()-appliesBefore)/float64(files), "placement-applies/file")
			proposals, proposalEntries := leader.a.ProposalCount()
			b.ReportMetric(float64(proposals-proposalsBefore)/float64(files), "proposals/file")
			b.ReportMetric(float64(proposalEntries-proposalEntriesBefore)/float64(files), "proposal-entries/file")
			if commits == 0 {
				b.Fatal("leader native engine reported no commits")
			}
			file, err := client.OpenData(ctx, last.Entry.Inode)
			if err != nil {
				b.Fatalf("open last whole-file write: %v", err)
			}
			got := make([]byte, len(lastBody))
			n, err := file.ReadAt(ctx, got, 0)
			if err != nil || n != len(lastBody) || !bytes.Equal(got, lastBody) {
				b.Fatalf("read back last whole-file write n=%d err=%v equal=%t", n, err, bytes.Equal(got, lastBody))
			}
		})
	}
}
