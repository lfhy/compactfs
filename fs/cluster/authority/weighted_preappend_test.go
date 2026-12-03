package authority

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// These are actual weighted Node admissions, not injected proposal results.
// One voter suffices for this local adapter boundary; no network quorum,
// throughput or cross-host qualification is inferred from it.
func TestWeightedPreappendRefusalKeepsActivation(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		proof, batch, cancel bool
	}{
		{name: "scalar-canceled-prepare", cancel: true},
		{name: "proof-canceled-prepare", proof: true, cancel: true},
		{name: "wal-batch-canceled-prepare", batch: true, cancel: true},
		{name: "scalar-node-entry-limit"},
		{name: "wal-batch-node-entry-limit", batch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			a := openApplyTestAuthority(t, filepath.Join(t.TempDir(), "authority"))
			n := openMixedBatchNative(t, filepath.Join(t.TempDir(), "native.db"))
			t.Cleanup(func() {
				cancel()
				if err := a.Close(); err != nil {
					t.Error(err)
				}
			})
			d := &walOnlyTestDomain{}
			if err := a.Register("native", n.apply); err != nil {
				t.Fatal(err)
			}
			if err := a.RegisterWatermark("native", func(context.Context) (uint64, error) { s, err := n.state(); return s.Sequence, err }); err != nil {
				t.Fatal(err)
			}
			if err := a.RegisterWALOnlyBatch("wal-memory", d.apply, d.stage, walBatchStage(d)); err != nil {
				t.Fatal(err)
			}
			if err := a.RegisterWatermark("wal-memory", func(context.Context) (uint64, error) { return d.state().Sequence, nil }); err != nil {
				t.Fatal(err)
			}
			// Configuration is immutable after Start. Authority accepts these payloads,
			// while the deliberately smaller Node rejects their encoded commands.
			cfg := raft.Config{Directory: filepath.Join(a.cfg.Directory, "raft"), ClusterID: "preappend-refusal", NodeID: a.cfg.NodeID,
				Members: []raft.Member{{ID: a.cfg.NodeID, Weight: 1, Priority: 1}}, ElectionTimeout: 100 * time.Millisecond,
				HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond, MaxEntryBytes: 1024}
			if err := raft.Initialize(cfg); err != nil {
				t.Fatal(err)
			}
			var activations atomic.Uint64
			if err := a.StartWeightedRaft(ctx, cfg, func(context.Context, Status) error { activations.Add(1); return nil }); err != nil {
				t.Fatal(err)
			}
			postCommitWait(t, ctx, func() bool { return a.Status().Active }, "preappend activation")
			if _, err := a.Transact(ctx, "native", postCommitPrepare("seed")); err != nil {
				t.Fatal(err)
			}

			before := a.Status()
			beforeRaft := a.RaftStatus()
			beforeJournalTx := authorityWriteTxID(t, a)
			beforeNative, nerr := n.state()
			if nerr != nil {
				t.Fatal(nerr)
			}
			beforeNativeTx := weightedPreappendNativeTx(t, n.db)
			beforeCalls, beforeSyncs := n.calls.Load(), n.syncs.Load()
			beforeWAL, beforeStages, beforePublishes, beforeDiscards := d.state(), d.stages.Load(), d.publishes.Load(), d.discards.Load()
			beforeActivations := activations.Load()
			call, cancelCall := context.WithCancel(ctx)
			defer cancelCall()
			prepares := 0
			prepare := func(_ context.Context, seq uint64) ([]byte, error) {
				prepares++
				value := "prepared"
				if !tc.cancel {
					value = strings.Repeat("x", 1024)
				}
				payload, err := json.Marshal(walOnlyTestValue{Sequence: seq, Value: value})
				if err != nil {
					return nil, err
				}
				if len(payload) > a.cfg.MaxEntryBytes {
					t.Fatalf("fixture payload exceeds Authority limit")
				}
				if tc.cancel {
					cancelCall()
				}
				return payload, nil
			}
			var result Result
			var proof *PostCommitProof
			var results []Result
			var err error
			if tc.batch {
				results, err = a.TransactWALOnlyBatch(call, "wal-memory", func(ctx context.Context, seq uint64) ([][]byte, error) {
					b, err := prepare(ctx, seq)
					return [][]byte{b}, err
				})
			} else if tc.proof {
				result, proof, err = a.TransactWithPostCommitProof(call, "native", prepare)
			} else {
				result, err = a.Transact(call, "native", prepare)
			}
			if tc.cancel {
				if !errors.Is(err, context.Canceled) {
					t.Errorf("prepare cancellation cause lost: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "weighted raft proposal") || !strings.Contains(err.Error(), "limit") {
				t.Errorf("expected actual Node encoded-command limit refusal: %v", err)
			}
			if errors.Is(err, ErrIndeterminate) {
				t.Errorf("definite preappend refusal incorrectly indeterminate: %v", err)
			}
			if prepares != 1 || result != (Result{}) || proof != nil || results != nil {
				t.Errorf("refusal ownership: prepare=%d result=%+v proof=%v batch=%+v", prepares, result, proof, results)
			}
			after := a.Status()
			t.Logf("observed refusal err=%v active=%v term=%d activation=%d raft=%+v", err, after.Active, after.Term, after.Activation, a.RaftStatus())
			if !after.Active || after.Activation != before.Activation || after.Term != before.Term || activations.Load() != beforeActivations {
				t.Errorf("preappend refusal retired or repeated activation: before=%+v after=%+v callbacks=%d->%d", before, after, beforeActivations, activations.Load())
			}
			if after.Last != before.Last || after.Committed != before.Committed || after.Applied != before.Applied || after.HeadHash != before.HeadHash || after.Pending != before.Pending || !reflect.DeepEqual(after.DomainApplied, before.DomainApplied) {
				t.Errorf("refusal changed application journal cut: before=%+v after=%+v", before, after)
			}
			if afterRaft := a.RaftStatus(); afterRaft != beforeRaft {
				t.Errorf("refusal changed actual Raft cut: before=%+v after=%+v", beforeRaft, afterRaft)
			}
			if tx := authorityWriteTxID(t, a); tx != beforeJournalTx {
				t.Errorf("refusal wrote Authority DB: %d->%d", beforeJournalTx, tx)
			}
			afterNative, nerr := n.state()
			if nerr != nil {
				t.Fatal(nerr)
			}
			if afterNative != beforeNative || weightedPreappendNativeTx(t, n.db) != beforeNativeTx || n.calls.Load() != beforeCalls || n.syncs.Load() != beforeSyncs {
				t.Errorf("refusal changed native state/Apply/Sync")
			}
			if d.state() != beforeWAL || d.stages.Load() != beforeStages || d.publishes.Load() != beforePublishes || d.discards.Load() != beforeDiscards {
				t.Errorf("refusal entered WAL-only staging/publication")
			}
			// A fresh request must use the same real activation, without waiting for
			// the supervisor to manufacture a replacement admission generation.
			if tc.batch {
				results, err = a.TransactWALOnlyBatch(ctx, "wal-memory", func(_ context.Context, seq uint64) ([][]byte, error) {
					b, err := json.Marshal(walOnlyTestValue{Sequence: seq, Value: "next"})
					return [][]byte{b}, err
				})
				if err != nil || len(results) != 1 || results[0].Sequence != before.Last+1 || d.state().Sequence != before.Last+1 {
					t.Errorf("fresh batch could not use unchanged activation: results=%+v err=%v", results, err)
				}
			} else {
				result, err = a.Transact(ctx, "native", postCommitPrepare("next"))
				if err != nil || result.Sequence != before.Last+1 {
					t.Errorf("fresh scalar could not use unchanged activation: result=%+v err=%v", result, err)
				}
			}
			if got := a.Status(); got.Activation != before.Activation || !got.Active || activations.Load() != beforeActivations {
				t.Errorf("fresh request required replacement activation: %+v callbacks=%d", got, activations.Load())
			}
		})
	}
}

func weightedPreappendNativeTx(t *testing.T, db *bolt.DB) uint64 {
	t.Helper()
	var id uint64
	if err := db.View(func(tx *bolt.Tx) error { id = uint64(tx.ID()); return nil }); err != nil {
		t.Fatal(err)
	}
	return id
}
