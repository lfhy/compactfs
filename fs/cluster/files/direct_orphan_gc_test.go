package files

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/cluster/placement"
)

// A direct writer may publish immutable RF3 objects and then be fenced or
// abandoned before its mapping commit. The namespace root never references
// those objects, so placement GC must prune their unreferenced index records
// while retaining live objects. The physical replicas stay protected until the
// Data grace/protection window, which this test does not shorten or bypass.
//
// This is single-process fixture evidence over the real authenticated
// Files/Data RPCs and the real placement authority; it is not the 24-hour
// production retention rehearsal, cross-host or power-loss evidence.
func TestDirectOrphanPlacementPrunedByRealGCAfterLeaseDrop(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var healthy atomic.Bool
	healthy.Store(true)
	f := newPublishCommitAdmissionFixtureStoreConfigured(t, nil, nil, func(cfg *placement.Config) {
		cfg.PrepareTTL = 50 * time.Millisecond
		base := cfg.Nodes
		cfg.Nodes = func() []placement.Member {
			members := base()
			if healthy.Load() {
				return members
			}
			// The placement index must still be prunable while every Data
			// member is unavailable; the physical sweep is a separate phase.
			degraded := make([]placement.Member, len(members))
			copy(degraded, members)
			for i := range degraded {
				degraded[i].Healthy = false
			}
			return degraded
		}
	})
	opened, err := f.files.client.CreateData(ctx, 1, "orphan-gc.bin", 0)
	if err != nil {
		t.Fatal(err)
	}
	remote := opened.(*File)
	baseline := bytes.Repeat([]byte{'b'}, 4096)
	if _, err := remote.WriteAt(ctx, baseline, 0); err != nil {
		t.Fatal(err)
	}
	if err := remote.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	live, err := f.namespace.Get(remote.Inode())
	if err != nil {
		t.Fatal(err)
	}
	store := f.files.server.cfg.Store
	roots := make([]clusterdata.Descriptor, 0, len(live.Chunks))
	for _, ref := range live.Chunks {
		key, err := chunk.Key(ref.Hash)
		if err != nil {
			t.Fatalf("live placement key %s: %v", ref.Hash, err)
		}
		record, err := store.Lookup(ctx, key)
		if err != nil {
			t.Fatalf("lookup live placement %s: %v", ref.Hash, err)
		}
		roots = append(roots, record.Descriptor)
	}
	if len(roots) == 0 {
		t.Fatal("baseline file has no live placement root")
	}
	begin, err := remote.call(ctx, "direct.begin", request{Offset: int64(len(baseline)), Size: int64(len(baseline))})
	if err != nil || begin.Direct == nil || begin.Direct.ID == "" {
		t.Fatalf("begin: reply=%+v err=%v", begin, err)
	}
	plan := *begin.Direct
	candidate := append(append([]byte(nil), baseline...), bytes.Repeat([]byte{'n'}, len(baseline))...)
	object, receipts, err := remote.uploadLeaf(ctx, &plan, candidate, chunk.Hash(candidate), directObject{})
	if err != nil || object.Existing || object.ID == "" {
		t.Fatalf("upload orphan RF3 object: object=%+v err=%v", object, err)
	}
	publish, err := remote.call(ctx, "direct.publish", request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts})
	if err != nil || publish.Object == nil || publish.Object.ID != object.ID || publish.Object.Ref.Hash != chunk.Hash(candidate) {
		t.Fatalf("publish orphan RF3 object without mapping: reply=%+v err=%v", publish, err)
	}
	orphanKey, err := chunk.Key(publish.Object.Ref.Hash)
	if err != nil {
		t.Fatalf("orphan placement key: %v", err)
	}
	orphanRecord, err := store.Lookup(ctx, orphanKey)
	if err != nil || orphanRecord.Descriptor.RawHash != publish.Object.Ref.Hash {
		t.Fatalf("orphan placement must exist before GC: record=%+v err=%v", orphanRecord, err)
	}
	afterPublish, err := f.namespace.Get(remote.Inode())
	if err != nil {
		t.Fatalf("namespace after publish: %v", err)
	}
	if len(afterPublish.Chunks) != len(live.Chunks) || afterPublish.Chunks[0] != live.Chunks[0] {
		t.Fatalf("published-but-uncommitted object changed the namespace mapping: before=%+v after=%+v", live, afterPublish)
	}
	// Drop the abandoned plan exactly like session close/expiry. ReleasePrepared
	// only returns the RAM reservation; the published placement stays until GC.
	f.files.server.mu.Lock()
	if f.files.server.leases[plan.ID] == nil {
		f.files.server.mu.Unlock()
		t.Fatal("abandoned plan missing before lease drop")
	}
	f.files.server.dropLease(plan.ID)
	f.files.server.mu.Unlock()
	retained, err := store.Lookup(ctx, orphanKey)
	if err != nil || retained.Descriptor.RawHash != publish.Object.Ref.Hash {
		t.Fatalf("lease drop must not delete a published placement: record=%+v err=%v", retained, err)
	}
	healthy.Store(false)
	time.Sleep(150 * time.Millisecond)
	report, err := store.GC(ctx, placement.GCOptions{
		Grace: time.Second, MaxObjects: 32, MaxBytes: 1 << 20,
		Freeze: func(_ context.Context, fn func() error) error { return fn() },
		Roots: func(context.Context) (placement.GCRoots, error) {
			return placement.GCRoots{Generation: "orphan-gc", Descriptors: roots}, nil
		},
		Validate: func(context.Context, string) error { return nil },
		Check:    func(context.Context) error { return nil },
	})
	if err != nil {
		t.Fatalf("real placement GC: %v", err)
	}
	if report.RemovedPlacements != 1 {
		t.Fatalf("GC must prune exactly the unreferenced published placement: %+v", report)
	}
	if _, err := store.Lookup(ctx, orphanKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("orphan placement survived GC: err=%v", err)
	}
	for _, ref := range live.Chunks {
		key, err := chunk.Key(ref.Hash)
		if err != nil {
			t.Fatalf("live placement key %s: %v", ref.Hash, err)
		}
		if _, err := store.Lookup(ctx, key); err != nil {
			t.Fatalf("GC pruned a live placement %s: %v", ref.Hash, err)
		}
	}
	if after, err := f.namespace.Get(remote.Inode()); err != nil || len(after.Chunks) != len(live.Chunks) || after.Chunks[0] != live.Chunks[0] {
		t.Fatalf("GC changed the committed namespace mapping: after=%+v err=%v", after, err)
	}
	if err := f.files.client.Close(); err != nil {
		t.Fatalf("close client after GC: %v", err)
	}
}
