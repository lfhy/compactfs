package files

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	bolt "go.etcd.io/bbolt"
)

func fusedCoverageRecentEntries(t *testing.T, authority *cm.Authority) []cm.Entry {
	t.Helper()
	var image bytes.Buffer
	if err := authority.ViewBarrier(t.Context(), func(cm.Status) error { return authority.Export(&image) }); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "coverage-authority.db")
	if err := os.WriteFile(path, image.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var entries []cm.Entry
	if err := db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("authority-entries-v1"))
		if bucket == nil {
			return os.ErrNotExist
		}
		return bucket.ForEach(func(_, raw []byte) error {
			var entry cm.Entry
			if err := json.Unmarshal(raw, &entry); err != nil {
				return err
			}
			entries = append(entries, entry)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if len(entries) > 8 {
		entries = entries[len(entries)-8:]
	}
	return entries
}

// newFusedDeferredCoverageFixture registers exactly the production weighted
// native/WAL ranges used by cmd/server: namespace->writerlease for create+lease
// and placement->namespace->writerlease for the fused publication. The deferred
// journal only merges ranges that match these registrations, so this fixture is
// the lane-coverage proof for the whole-file 10k c8 workload, not a synthetic
// single-domain shortcut.
func newFusedDeferredCoverageFixture(t *testing.T, deferred bool) *cdcConsensusFixture {
	t.Helper()
	var f *cdcConsensusFixture
	hooks := cdcConsensusNodeHooks{}
	hooks.AfterLeaseRegistration = func(id string, n *cdcConsensusNode) {
		if err := n.a.RegisterNativeWALSuffix("namespace", writerlease.Domain); err != nil {
			t.Fatalf("%s production native/WAL suffix: %v", id, err)
		}
		if err := n.a.RegisterNativeRangeWALSuffix([]string{"placement", "namespace"}, writerlease.Domain); err != nil {
			t.Fatalf("%s production native range/WAL suffix: %v", id, err)
		}
		if deferred {
			if err := n.a.EnableDeferredNativeWALJournal(); err != nil {
				t.Fatalf("%s enable deferred native/WAL journal: %v", id, err)
			}
		}
	}
	f = newConsensusFixtureAtRootWithNativeRange(t, t.TempDir(), true, false, true, true, true, true, hooks, func(cfg *ServerConfig) {
		cfg.FusedRelease = func(ctx context.Context, record writerlease.Record) ([]byte, bool) {
			if f == nil || f.nodes["a"] == nil || !f.nodes["a"].a.RelocatableReleaseReady(ctx) {
				return nil, false
			}
			payload, err := writerlease.RelocatableReleasePayload(record)
			if err != nil {
				return nil, false
			}
			return payload, true
		}
		cfg.FusedReleaseBatch = func(ctx context.Context, records []writerlease.Record) ([]byte, bool) {
			if f == nil || f.nodes["a"] == nil || !f.nodes["a"].a.RelocatableReleaseBatchReady(ctx) {
				return nil, false
			}
			payload, err := writerlease.RelocatableReleaseBatchPayload(records)
			if err != nil {
				return nil, false
			}
			return payload, true
		}
	})
	return f
}

func fusedCoverageLeader(t *testing.T, f *cdcConsensusFixture) (string, *cdcConsensusNode) {
	t.Helper()
	for id, node := range f.nodes {
		if node.a.Status().Role == cm.Leader {
			return id, node
		}
	}
	t.Fatal("no weighted leader in coverage fixture")
	return "", nil
}

// TestFusedWholeFileDeferredMergesProductionRanges measures the exact Authority
// bbolt transaction delta of one fused whole-file request. Baseline keeps the
// existing journal+applied transaction per registered range (four per file);
// deferred native/WAL journal merges each range into one transaction (two per
// file) without changing RF3, lease/fencing, CAS or the confirmation edge.
func TestFusedWholeFileDeferredMergesProductionRanges(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		t.Run(map[bool]string{false: "baseline", true: "deferred"}[deferred], func(t *testing.T) {
			f := newFusedDeferredCoverageFixture(t, deferred)
			leaderID, leader := fusedCoverageLeader(t, f)
			authorityPath := leader.directory + "/authority.db"
			deltas := map[string]uint64{}
			client, _ := newWholeFileClient(t, f.files, false, func(_ context.Context, method string, _ json.RawMessage, next func() (any, error)) (any, error) {
				if method != "direct.create_data_with_lease_begin_prepare" && method != "direct.publish_commit_close" {
					return next()
				}
				before, _ := cdcConsensusTxID(authorityPath)
				result, err := next()
				after, _ := cdcConsensusTxID(authorityPath)
				deltas[method] += after - before
				return result, err
			})
			if !client.HasWholeFileClose() {
				t.Fatal("whole-file capability not negotiated")
			}
			write := func(name string) {
				body := bytes.Repeat([]byte(name+"-fused-deferred-range"), 512)
				result, err := client.CreateDataWriteClose(f.ctx, 1, name, body)
				if err != nil {
					t.Fatalf("%s write: %v", name, err)
				}
				if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || result.File == nil {
					t.Fatalf("%s result=%+v", name, result)
				}
				publishCommitReadback(t, f.files, result.File.Inode(), body)
			}
			// The first request may allocate volume/plan state; measure a second
			// fresh file so the delta is the steady-state whole-file cost.
			write("fused-warmup")
			before, err := f.cut(leader)
			if err != nil {
				t.Fatal(err)
			}
			startStatus := leader.a.Status()
			clear(deltas)
			write("fused-measured")
			after, err := f.cut(leader)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("leader=%s deferred=%t start.Last=%d per-RPC Authority tx: prepare=%d publish=%d", leaderID, deferred, startStatus.Last, deltas["direct.create_data_with_lease_begin_prepare"], deltas["direct.publish_commit_close"])
			for _, entry := range fusedCoverageRecentEntries(t, leader.a) {
				if entry.Sequence > startStatus.Last {
					t.Logf("journal seq=%d domain=%s decision=%s", entry.Sequence, entry.Domain, entry.Decision)
				}
			}
			wantPrepare, wantPublish := uint64(2), uint64(2)
			if deferred {
				wantPrepare, wantPublish = 1, 1
			}
			if got := deltas["direct.create_data_with_lease_begin_prepare"]; got != wantPrepare {
				t.Fatalf("prepare Authority tx delta=%d want %d (deferred=%t)", got, wantPrepare, deferred)
			}
			if got := deltas["direct.publish_commit_close"]; got != wantPublish {
				t.Fatalf("publish Authority tx delta=%d want %d (deferred=%t)", got, wantPublish, deferred)
			}
			want := wantPrepare + wantPublish
			got := after.authority[leaderID] - before.authority[leaderID]
			if got != want {
				for id, count := range after.authority {
					t.Logf("%s authority tx delta=%d", id, count-before.authority[id])
				}
				t.Fatalf("fused whole-file Authority bbolt tx delta=%d want %d (leader=%s deferred=%t)", got, want, leaderID, deferred)
			}
			status := leader.a.Status()
			if status.Pending || status.Last != status.Applied || status.Committed != status.Last {
				t.Fatalf("leader cut not stable after fused write: %+v", status)
			}
		})
	}
}
