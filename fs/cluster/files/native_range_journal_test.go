package files

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestWholeFileNativeJournalRangeKeepsDurability(t *testing.T) {
	for _, nativeRange := range []bool{false, true} {
		for _, mode := range []struct {
			name   string
			count  int
			scalar bool
		}{{"scalar", 1, true}, {"batch3", 3, false}, {"batch8", 8, false}} {
			count := mode.count
			for _, nilProof := range []bool{false, true} {
				t.Run(fmt.Sprintf("range-%t/%s/nil-proof-%t", nativeRange, mode.name, nilProof), func(t *testing.T) {
					type nativeCut struct{ batches, commands, objects, applies uint64 }
					var evidenceMu sync.Mutex
					var commands []cm.DomainPayload
					var rangeResults []cm.Result
					var beforeNative map[string]nativeCut
					var proofCommits, syncsAtRange atomic.Int64
					var observed *wholeFileBatchProofEngine
					var f *cdcConsensusFixture
					f = newConsensusFixtureAtRootWithNativeRange(t, t.TempDir(), true, false, true, true, true, nativeRange, cdcConsensusNodeHooks{}, func(cfg *ServerConfig) {
						cfg.Store.SetBatchWithProofCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) (*cm.PostCommitProof, error) {
							leader := f.nodes["a"]
							before, err := f.cut(leader)
							if err != nil {
								return nil, err
							}
							baseline := make(map[string]nativeCut, len(f.nodes))
							for id, node := range f.nodes {
								baseline[id] = nativeCut{node.nativeBatches.Load(), node.nativeBatchCommands.Load(), node.objects.Load(), node.nativeApplies.Load()}
							}
							var planned []cm.DomainPayload
							results, proof, err := leader.a.TransactBatchWithPostCommitProof(ctx, func(call context.Context, first uint64) ([]cm.DomainPayload, error) {
								values, err := prepare(call, first)
								for _, value := range values {
									planned = append(planned, cm.DomainPayload{Domain: value.Domain, Payload: append([]byte(nil), value.Payload...)})
								}
								return values, err
							})
							if err != nil {
								proof.Revoke()
								return nil, err
							}
							if len(results) != count+1 || len(planned) != count+1 || proof == nil {
								proof.Revoke()
								return nil, fmt.Errorf("incomplete native/proof range: results=%d commands=%d proof=%t", len(results), len(planned), proof != nil)
							}
							domain, sequence, ok := proof.RangeTail()
							if !ok || domain != "namespace" || sequence != results[count].Sequence {
								proof.Revoke()
								return nil, fmt.Errorf("proof tail=%s/%d valid=%t want namespace/%d", domain, sequence, ok, results[count].Sequence)
							}
							payloads := make([][]byte, len(planned))
							for index := range planned {
								payloads[index] = planned[index].Payload
							}
							if err := f.recordGroup(leader, before, results[0].Sequence, payloads); err != nil {
								proof.Revoke()
								return nil, err
							}
							evidenceMu.Lock()
							commands, rangeResults, beforeNative = planned, results, baseline
							evidenceMu.Unlock()
							proofCommits.Add(1)
							syncsAtRange.Store(observed.syncs.Load())
							if nilProof {
								proof.Revoke()
								return nil, nil
							}
							return proof, nil
						})
					})
					observed = &wholeFileBatchProofEngine{Engine: f.nodes["a"].engine}
					f.namespace.Store().Engine = observed
					client, calls := newWholeFileClient(t, f.files, false, nil)
					items := make([]WholeFileWriteItem, count)
					for index := range items {
						items[index] = WholeFileWriteItem{Name: fmt.Sprintf("native-proof-%d", index), Body: bytes.Repeat([]byte{byte('a' + index)}, 4096)}
					}
					puts := f.dataPuts.Load()
					var results []WholeFileCloseResult
					var err error
					if mode.scalar {
						var result WholeFileCloseResult
						result, err = client.CreateDataWriteClose(f.ctx, 1, items[0].Name, items[0].Body)
						results = []WholeFileCloseResult{result}
					} else {
						results, err = client.CreateDataWriteCloseBatch(f.ctx, 1, items)
					}
					if err != nil {
						t.Fatal(err)
					}
					wantConfirms, wantSyncs := int64(1), int64(0)
					if nilProof {
						wantConfirms, wantSyncs = 0, 1
					}
					if gotSyncs := observed.syncs.Load() - syncsAtRange.Load(); proofCommits.Load() != 1 || observed.confirms.Load() != wantConfirms || observed.accepted.Load() != wantConfirms || gotSyncs != wantSyncs {
						t.Fatalf("proof commits/confirms/accepted/post-range Sync=%d/%d/%d/%d want=1/%d/%d/%d", proofCommits.Load(), observed.confirms.Load(), observed.accepted.Load(), gotSyncs, wantConfirms, wantConfirms, wantSyncs)
					}
					wantMethod, otherMethod := publishCloseBatchMethod, "direct.publish_commit_close"
					if mode.scalar {
						wantMethod, otherMethod = otherMethod, wantMethod
					}
					if calls.count(wantMethod) != 1 || calls.count(otherMethod) != 0 || f.dataPuts.Load()-puts != int64(3*count) {
						t.Fatalf("final %s RPCs=%d other=%d Data PUTs=%d want=1/0/%d", wantMethod, calls.count(wantMethod), calls.count(otherMethod), f.dataPuts.Load()-puts, 3*count)
					}
					evidenceMu.Lock()
					planned, committed, nativeBefore := commands, rangeResults, beforeNative
					evidenceMu.Unlock()
					if len(planned) != count+1 || len(committed) != count+1 || len(results) != count {
						t.Fatalf("planned/committed/files=%d/%d/%d want=%d/%d/%d", len(planned), len(committed), len(results), count+1, count+1, count)
					}
					for index, command := range planned {
						wantDomain := "placement"
						if index == count {
							wantDomain = "namespace"
						}
						if command.Domain != wantDomain || len(command.Payload) == 0 || committed[index].Sequence != committed[0].Sequence+uint64(index) {
							t.Fatalf("command %d domain=%s sequence=%d want=%s/%d", index, command.Domain, committed[index].Sequence, wantDomain, committed[0].Sequence+uint64(index))
						}
					}
					groups := f.groupSnapshot()
					if len(groups) != 2 {
						t.Fatalf("create/final groups=%d want=2", len(groups))
					}
					final := groups[1]
					if final.first != committed[0].Sequence || final.last != committed[count].Sequence || len(final.payloads) != count+1 || final.raftTx != 2 {
						t.Fatalf("final native/namespace group=%+v", final)
					}
					for index, result := range results {
						if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || result.File == nil || result.Object == nil {
							t.Fatalf("native batch file %d result=%+v", index, result)
						}
						publishCommitReadback(t, f.files, result.File.Inode(), items[index].Body)
					}
					f.files.server.flushLeaseCleanup()
					waitCleanupTasks(t, f.files.server)
					if _, err := f.cut(f.nodes["a"]); err != nil {
						t.Fatal(err)
					}
					for id, node := range f.nodes {
						baseline := nativeBefore[id]
						wantAuthority, wantBatches, wantCommands, wantApplies := uint64(4), uint64(1), uint64(count), uint64(0)
						if nativeRange {
							wantAuthority = 2
						}
						if count == 1 {
							wantBatches, wantCommands, wantApplies = 0, 0, 1
						}
						if batches, applied, objects, applies := node.nativeBatches.Load()-baseline.batches, node.nativeBatchCommands.Load()-baseline.commands, node.objects.Load()-baseline.objects, node.nativeApplies.Load()-baseline.applies; batches != wantBatches || applied != wantCommands || objects != uint64(count) || applies != wantApplies || final.nativeTx[id] != 1 || final.authorityTx[id] != wantAuthority || final.namespaceTx[id] != 1 || final.namespaceSyncs[id] != 1 {
							t.Fatalf("%s range=%t callbacks batch/commands/objects/scalar=%d/%d/%d/%d Tx authority/placement/namespace=%d/%d/%d native namespace Sync=%d", id, nativeRange, batches, applied, objects, applies, final.authorityTx[id], final.nativeTx[id], final.namespaceTx[id], final.namespaceSyncs[id])
						}
						t.Logf("range=%t %s %s final AuthorityTx=%d placementTx=%d namespaceTx=%d namespaceSync=%d callbacks batch/scalar=%d/%d originalCommands=%d RaftTx=%d", nativeRange, mode.name, id, final.authorityTx[id], final.nativeTx[id], final.namespaceTx[id], final.namespaceSyncs[id], wantBatches, wantApplies, len(planned), final.raftTx)
						status := node.a.Status()
						placementSequence, err := node.store.AppliedSequence(f.ctx)
						if err != nil {
							t.Fatal(id, err)
						}
						namespaceSequence, err := meta.ReadReplicatedSequence(f.ctx, node.engine.Base(), "namespace")
						if err != nil || status.Pending || status.Last != status.Committed || status.Committed != status.Applied || status.Applied < final.last || status.DomainApplied["placement"] != final.last-1 || placementSequence != final.last-1 || status.DomainApplied["namespace"] != final.last || namespaceSequence != final.last {
							t.Fatalf("%s incomplete Authority/native cut: %+v placement=%d namespace=%d err=%v", id, status, placementSequence, namespaceSequence, err)
						}
						for index, result := range results {
							key, err := chunk.Key(result.Object.Ref.Hash)
							if err != nil {
								t.Fatal(err)
							}
							record, err := node.store.Lookup(f.ctx, key)
							if err != nil || record.Reference() != result.Object.Ref {
								t.Fatalf("%s file %d canonical=%+v err=%v", id, index, record, err)
							}
							reader, err := node.store.Get(f.ctx, key)
							if err != nil {
								t.Fatal(id, index, err)
							}
							body, readErr := io.ReadAll(reader)
							closeErr := reader.Close()
							if readErr != nil || closeErr != nil || !bytes.Equal(body, items[index].Body) {
								t.Fatalf("%s file %d full readback: read=%v close=%v bytes=%d", id, index, readErr, closeErr, len(body))
							}
						}
					}
					f.close(t)
					for id, node := range f.nodes {
						journal := cdcConsensusJournal(t, node)
						for index, command := range planned {
							sequence := committed[index].Sequence
							if sequence == 0 || sequence > uint64(len(journal)) {
								t.Fatalf("%s original sequence missing %d", id, sequence)
							}
							entry := journal[sequence-1]
							if entry.Domain != command.Domain || !bytes.Equal(entry.Payload, command.Payload) {
								t.Fatalf("%s original final command changed at %d", id, sequence)
							}
						}
					}
				})
			}
		}
	}
}
