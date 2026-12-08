package files

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/cluster/placement"
)

// TestDirectOrphanObjectsDeletedOnAllMembersByRealGC proves the physical half
// of direct/session orphan retention: after a published-but-uncommitted RF3
// object's placement record is pruned, a real Store.GC reaches every healthy
// Data member through the authenticated inventory/delete protocol and removes
// both the object and its descriptor only after the Data protection window has
// expired. Live, root-referenced objects and the committed namespace mapping
// must survive.
//
// This is single-process fixture evidence with short test-only TTLs. It is not
// the production 24-hour retention rehearsal, a crash-leader-change
// composition, cross-host or power-loss evidence.
func TestDirectOrphanObjectsDeletedOnAllMembersByRealGC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	f := newDirectFixtureWithData(t, false, nil, func(cfg *placement.Config) {
		cfg.PrepareTTL = 50 * time.Millisecond
	}, nil, func(cfg *clusterdata.ServerConfig) {
		cfg.MaintenancePath = t.TempDir() + "/inventory.db"
		cfg.ProtectionTTL = 50 * time.Millisecond
		cfg.MinGCAge = 10 * time.Millisecond
		cfg.RequestTimeout = 5 * time.Second
		cfg.Guard = func(_ context.Context, fn func() error) error { return fn() }
	}, "raw")

	file, err := f.client.CreateData(ctx, 1, "orphan-sweep.bin", 0600)
	if err != nil {
		t.Fatal(err)
	}
	remote := file.(*File)
	baseline := bytes.Repeat([]byte{'b'}, 4096)
	if _, err := remote.WriteAt(ctx, baseline, 0); err != nil {
		t.Fatal(err)
	}
	if err := remote.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	store := f.server.cfg.Store
	roots := make([]clusterdata.Descriptor, 0, 1)
	liveKey, err := chunk.Key(chunk.Hash(baseline))
	if err != nil {
		t.Fatal(err)
	}
	liveRecord, err := store.Lookup(ctx, liveKey)
	if err != nil {
		t.Fatalf("lookup live placement: %v", err)
	}
	roots = append(roots, liveRecord.Descriptor)

	begin, err := remote.call(ctx, "direct.begin", request{Offset: int64(len(baseline)), Size: int64(len(baseline))})
	if err != nil || begin.Direct == nil || begin.Direct.ID == "" {
		t.Fatalf("begin: reply=%+v err=%v", begin, err)
	}
	plan := *begin.Direct
	candidate := append(append([]byte(nil), baseline...), bytes.Repeat([]byte{'x'}, len(baseline))...)
	object, receipts, err := remote.uploadLeaf(ctx, &plan, candidate, chunk.Hash(candidate), directObject{})
	if err != nil || object.Existing || object.ID == "" {
		t.Fatalf("upload orphan RF3 object: object=%+v err=%v", object, err)
	}
	publish, err := remote.call(ctx, "direct.publish", request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts})
	if err != nil || publish.Object == nil || publish.Object.ID != object.ID {
		t.Fatalf("publish orphan RF3 object without mapping: reply=%+v err=%v", publish, err)
	}
	orphanKey, err := chunk.Key(publish.Object.Ref.Hash)
	if err != nil {
		t.Fatal(err)
	}
	orphan, err := store.Lookup(ctx, orphanKey)
	if err != nil {
		t.Fatalf("orphan placement must exist before GC: %v", err)
	}
	f.server.mu.Lock()
	if f.server.leases[plan.ID] == nil {
		f.server.mu.Unlock()
		t.Fatal("abandoned plan missing before lease drop")
	}
	f.server.dropLease(plan.ID)
	f.server.mu.Unlock()

	// Let both the placement PrepareTTL and the Data protection window expire,
	// then run a real GC whose grace is older than the object's durable time.
	time.Sleep(400 * time.Millisecond)
	report, err := store.GC(ctx, placement.GCOptions{
		Grace: 300 * time.Millisecond, MaxObjects: 32, MaxBytes: 1 << 20,
		Freeze: func(_ context.Context, fn func() error) error { return fn() },
		Roots: func(context.Context) (placement.GCRoots, error) {
			return placement.GCRoots{Generation: "orphan-sweep", Descriptors: roots}, nil
		},
		Validate: func(context.Context, string) error { return nil },
		Check:    func(context.Context) error { return nil },
	})
	if err != nil {
		t.Fatalf("real placement GC: %v", err)
	}
	if report.RemovedPlacements != 1 || report.Deleted != 3 || report.Bytes != 3*int64(len(candidate)) {
		t.Fatalf("GC must prune one placement and delete three physical replicas: %+v", report)
	}
	if _, err := store.Lookup(ctx, orphanKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("orphan placement survived GC: %v", err)
	}
	descriptorKey := "clusterdata/v1/descriptors/" + orphan.Descriptor.ObjectID + ".json"
	for id, member := range f.dataBackends {
		if _, err := member.Stat(ctx, clusterdata.ObjectKey(orphan.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("%s retained deleted orphan object: %v", id, err)
		}
		if _, err := member.Stat(ctx, descriptorKey); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("%s retained deleted orphan descriptor: %v", id, err)
		}
		if _, err := member.Stat(ctx, clusterdata.ObjectKey(liveRecord.Descriptor)); err != nil {
			t.Fatalf("%s lost the live object: %v", id, err)
		}
	}
	peer, err := f.peer.OpenData(ctx, remote.Inode())
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(baseline))
	if n, err := peer.ReadAt(ctx, got, 0); err != nil || n != len(baseline) || !bytes.Equal(got, baseline) {
		t.Fatalf("committed content changed after orphan sweep: n=%d err=%v equal=%t", n, err, bytes.Equal(got, baseline))
	}
	if err := f.client.Close(); err != nil {
		t.Fatalf("close client after sweep: %v", err)
	}
}
