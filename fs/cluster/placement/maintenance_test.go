package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func testMaintenanceOptions() MaintenanceOptions {
	return MaintenanceOptions{MaxObjects: 16, MaxBytes: 1 << 20, Check: func(context.Context) error { return nil }, VerifyReceipt: func(r clusterdata.Receipt) error {
		if r.Signature != "receipt:"+r.NodeID {
			return errors.New("invalid durable signature")
		}
		return nil
	}}
}

func TestRepairRestoresRF3OnFourthHTTPNodeAndRetainsOldEntities(t *testing.T) {
	top := newTopology(t, 4)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	t.Cleanup(func() { _ = store.Close() })
	a, _ := store.Scope("a")
	want := bytes.Repeat([]byte("recover verified encoded bytes"), 400)
	if err := a.Put(context.Background(), "object", bytes.NewReader(want), int64(len(want))); err != nil {
		t.Fatal(err)
	}
	before, _ := a.Lookup(context.Background(), "object")
	failed := before.Replicas[0]
	top.nodes[failed.NodeID].fail.Store(true) // lease still present: verify actual HTTP health
	report, err := store.Repair(context.Background(), testMaintenanceOptions())
	if err != nil || report.Repaired != 1 || report.Copied != 1 {
		t.Fatalf("repair report=%+v err=%v", report, err)
	}
	after, err := a.Lookup(context.Background(), "object")
	if err != nil || len(after.Replicas) != Replicas || after.Descriptor != before.Descriptor {
		t.Fatalf("new record=%+v err=%v", after, err)
	}
	for _, r := range after.Replicas {
		if r == failed {
			t.Fatal("failed replica retained")
		}
		if _, err := top.nodes[r.NodeID].b.Stat(context.Background(), clusterdata.ObjectKey(after.Descriptor)); err != nil {
			t.Fatalf("new replica not durable: %v", err)
		}
	}
	if got := readObject(t, a, "object"); !bytes.Equal(got, want) {
		t.Fatal("RF3 repair changed bytes")
	}
	if _, err := top.nodes[failed.NodeID].b.Stat(context.Background(), clusterdata.ObjectKey(before.Descriptor)); err != nil {
		t.Fatal("repair eagerly deleted the old entity")
	}
}

func TestRebalanceDrainingHTTPReplicaAndCancellationCAS(t *testing.T) {
	for _, mode := range []string{"success", "cancel", "cas", "incarnation", "receipt", "gate"} {
		t.Run(mode, func(t *testing.T) {
			top := newTopology(t, 4)
			store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
			t.Cleanup(func() { _ = store.Close() })
			ctx := context.Background()
			want := bytes.Repeat([]byte("migration data"), 1024)
			if err := store.Put(ctx, "key", bytes.NewReader(want), int64(len(want))); err != nil {
				t.Fatal(err)
			}
			before, _ := store.Lookup(ctx, "key")
			drain := before.Replicas[0]
			top.mu.Lock()
			for i := range top.members {
				if top.members[i].NodeID == drain.NodeID {
					top.members[i].Draining = true
				}
			}
			top.mu.Unlock()
			var replacement Member
			for _, m := range top.Members() {
				present := false
				for _, r := range before.Replicas {
					present = present || m.NodeID == r.NodeID
				}
				if !present {
					replacement = m
				}
			}
			opts := testMaintenanceOptions()
			switch mode {
			case "cancel":
				top.nodes[replacement.NodeID].putDelay.Store(int64(80 * time.Millisecond))
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 20*time.Millisecond)
				defer cancel()
			case "cas":
				store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
					concurrent := before
					concurrent.ModTime = concurrent.ModTime.Add(time.Second)
					data, _ := json.Marshal(indexMutation{Version: 1, Key: "key", Record: &concurrent})
					if err := store.Apply(ctx, 0, data); err != nil {
						return err
					}
					_, err := prepare(ctx, 1)
					return err
				})
			case "incarnation":
				opts.VerifyReceipt = func(r clusterdata.Receipt) error {
					top.mu.Lock()
					defer top.mu.Unlock()
					for i := range top.members {
						if top.members[i].NodeID == replacement.NodeID {
							top.members[i].StorageIncarnation = "replacement-disk"
						}
					}
					return nil
				}
			case "receipt":
				opts.VerifyReceipt = func(clusterdata.Receipt) error { return errors.New("forged signature") }
			case "gate":
				opts.Check = func(context.Context) error { return errors.New("fenced metadata writer") }
			}
			report, err := store.Rebalance(ctx, opts)
			if mode == "success" {
				if err != nil || report.Moved != 1 || report.Copied != 1 {
					t.Fatalf("rebalance report=%+v err=%v", report, err)
				}
			} else if err == nil {
				t.Fatalf("%s migration unexpectedly committed: %+v", mode, report)
			}
			after, err := store.Lookup(context.Background(), "key")
			if err != nil {
				t.Fatal(err)
			}
			if mode != "success" && !sameReplicas(before.Replicas, after.Replicas) {
				t.Fatal("failed/canceled migration changed placement")
			}
			if mode == "cas" && !after.ModTime.Equal(before.ModTime.Add(time.Second)) {
				t.Fatal("CAS overwrote concurrent placement update")
			}
			if got := readObject(t, store, "key"); !bytes.Equal(got, want) {
				t.Fatal("migration lost committed bytes")
			}
			if _, err := top.nodes[drain.NodeID].b.Stat(context.Background(), clusterdata.ObjectKey(before.Descriptor)); err != nil {
				t.Fatal("migration deleted old entity")
			}
		})
	}
}

func TestWeightedRendezvousRetainsLegacyOrderAndUsesCapacity(t *testing.T) {
	var members []Member
	for i := 0; i < 10; i++ {
		members = append(members, Member{NodeID: fmt.Sprint("n", i), StorageIncarnation: "disk", Endpoints: []string{"http://127.0.0.1:1"}, Healthy: true})
	}
	legacy := append([]Member(nil), members...)
	sort.Slice(legacy, func(i, j int) bool {
		return chunk.Hash([]byte("key\x00"+legacy[i].NodeID)) > chunk.Hash([]byte("key\x00"+legacy[j].NodeID))
	})
	got, err := Placement("key", members)
	if err != nil {
		t.Fatal(err)
	}
	for i := range got {
		if got[i].NodeID != legacy[i].NodeID {
			t.Fatal("zero weight changed legacy equal placement order")
		}
	}
	members[0].Weight = 8
	counts := map[string]int{}
	for i := 0; i < 5000; i++ {
		ranked, err := Placement(fmt.Sprint(i), members)
		if err != nil {
			t.Fatal(err)
		}
		counts[ranked[0].NodeID]++
	}
	if counts["n0"] < 2000 || counts["n0"] < counts["n1"]*4 {
		t.Fatalf("weights did not affect distribution: %v", counts)
	}
	members = members[:4]
	members[0].Weight, members[0].Capacity, members[0].FreeBytes = 0, 100, 0
	placement, err := Placement("key", members)
	if err != nil || len(placement) != 3 {
		t.Fatalf("full disk exclusion: %v", err)
	}
	for _, m := range placement {
		if m.NodeID == "n0" {
			t.Fatal("full disk received new placement")
		}
	}
	members[1].Draining = true
	if _, err := Placement("key", members); !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("draining weakened RF3: %v", err)
	}
	members[1].Draining, members[1].Weight = false, math.NaN()
	if _, err := Placement("key", members); err == nil {
		t.Fatal("NaN weight accepted")
	}
}

func TestMaintenancePagesAndBackgroundCancellation(t *testing.T) {
	top := newTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	t.Cleanup(func() { _ = store.Close() })
	for i := 0; i < 3; i++ {
		if err := store.Put(context.Background(), fmt.Sprint(i), bytes.NewReader([]byte("data")), 4); err != nil {
			t.Fatal(err)
		}
	}
	opts := testMaintenanceOptions()
	opts.MaxObjects = 1
	seen := 0
	for {
		report, err := store.Repair(context.Background(), opts)
		if err != nil || report.Scanned != 1 {
			t.Fatalf("page=%+v err=%v", report, err)
		}
		seen += report.Scanned
		if report.Next == "" {
			break
		}
		opts.Cursor = report.Next
	}
	if seen != 3 {
		t.Fatalf("scan skipped/duplicated objects: %d", seen)
	}
	ctx, cancel := context.WithCancel(context.Background())
	opts.OnResult = func(MaintenanceReport, error) { cancel() }
	if err := store.RunMaintenance(ctx, time.Millisecond, opts); !errors.Is(err, context.Canceled) {
		t.Fatalf("maintenance failed to join cancellation: %v", err)
	}
}
