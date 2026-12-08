package placement

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func newMaintenanceTopology(t *testing.T, n int) *topology {
	t.Helper()
	top := &topology{nodes: map[string]*testNode{}}
	keys := map[string]cluster.NodeKeys{}
	for i := 0; i < n; i++ {
		keys[fmt.Sprint("n", i)] = cluster.NodeKeys{TokenKey: strings.Repeat(fmt.Sprint(i)+"t", 32), SecretKey: strings.Repeat(fmt.Sprint(i)+"s", 32), ReceiptKey: strings.Repeat(fmt.Sprint(i)+"r", 32)}
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "gc", Incarnation: "meta", Nodes: keys})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		id, inc := fmt.Sprint("n", i), fmt.Sprint("disk", i)
		objects, err := backend.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		server, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: id, StorageIncarnation: inc, Backend: objects, StagingDir: t.TempDir(), MaintenancePath: filepath.Join(t.TempDir(), "inventory.db"), ProtectionTTL: time.Nanosecond, MinGCAge: time.Nanosecond,
			Guard: func(_ context.Context, fn func() error) error { return fn() },
			Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
				v, err := authority.VerifyRequest(r, id, string(op), clusterdata.TransferObject(tr))
				if err != nil {
					return err
				}
				if g := v.Claims.Grant; g.NamespaceID != tr.Descriptor.NamespaceID || g.StorageIncarnation != tr.StorageIncarnation || g.UploadID != tr.UploadID || g.AttemptID != tr.AttemptID {
					return errors.New("scope mismatch")
				}
				return nil
			},
			SignReceipt: func(r clusterdata.Receipt) (string, error) {
				return cluster.SignReceipt(keys[id].ReceiptKey, clusterdata.ReceiptBytes(r)), nil
			},
			SignResponse: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer, h http.Header) error {
				_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), id)
				if err != nil {
					return err
				}
				h.Set(clusterdata.ResponseSignatureHeader, cluster.SignResponseProof(secret, clusterdata.ResponseProof(r, op, tr, h, 200)))
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = server.Close() })
		h := httptest.NewServer(server)
		t.Cleanup(h.Close)
		top.nodes[id] = &testNode{b: objects, h: h}
		top.members = append(top.members, Member{NodeID: id, StorageIncarnation: inc, Endpoints: []string{h.URL}, Healthy: true})
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{
		Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
			credentials, err := authority.Issue("meta", cluster.Grant{NamespaceID: tr.Descriptor.NamespaceID, TargetNodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Operation: string(op), PlanID: "gc", UploadID: tr.UploadID, AttemptID: tr.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(tr)}, Expires: time.Now().Add(time.Minute)})
			if err != nil {
				return err
			}
			return cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(op), Object: clusterdata.TransferObject(tr), RequestID: "request"})
		},
		VerifyResponse: func(resp *http.Response, op clusterdata.Operation, tr clusterdata.Transfer) error {
			_, secret, err := authority.VerifyCredentials(resp.Request.Header.Get(cluster.HeaderAccessKey), resp.Request.Header.Get(cluster.HeaderSecurityToken), tr.NodeID)
			if err != nil {
				return err
			}
			return clusterdata.VerifyResponse(secret, resp, op, tr)
		},
		VerifyReceipt: func(r clusterdata.Receipt) error {
			return cluster.VerifyReceipt(keys[r.NodeID].ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	top.client = client
	t.Cleanup(client.Close)
	return top
}

func TestGCFreezesPublicationAndRetainsCurrentBackupPreparedRoots(t *testing.T) {
	top := newMaintenanceTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	t.Cleanup(func() { _ = store.Close() })
	a, _ := store.Scope("scope-a")
	ctx := context.Background()
	records := map[string]Record{}
	for _, key := range []string{"live", "backup", "orphan", "unreferenced-index"} {
		payload := []byte("bytes for " + key)
		if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		records[key], _ = a.Lookup(ctx, key)
	}
	if err := a.Delete(ctx, "orphan"); err != nil {
		t.Fatal(err)
	}
	preparedBytes := []byte("old uploaded bytes with a live unpublished prepare")
	d, err := clusterdata.NewScopedDescriptor("scope-a", chunk.Hash(preparedBytes), int64(len(preparedBytes)), "raw", preparedBytes)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := a.Prepare(ctx, "prepared", d)
	if err != nil {
		t.Fatal(err)
	}
	for _, replica := range prepared.Record.Replicas {
		member, _ := findMember(top.Members(), replica)
		tr := clusterdata.Transfer{Descriptor: d, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation, UploadID: prepared.UploadID, AttemptID: prepared.AttemptID}
		if _, err := top.client.Put(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, tr, bytes.NewReader(preparedBytes)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(3 * time.Millisecond)
	var freeze sync.Mutex
	frozen := false
	opts := GCOptions{Grace: time.Millisecond, MaxObjects: 100, PageSize: 2,
		Freeze: func(ctx context.Context, fn func() error) error {
			freeze.Lock()
			defer freeze.Unlock()
			frozen = true
			defer func() { frozen = false }()
			return fn()
		},
		Roots: func(context.Context) (GCRoots, error) {
			if !frozen {
				t.Error("capture ran outside freeze")
			}
			return GCRoots{Generation: "catalog-generation", Descriptors: []clusterdata.Descriptor{records["live"].Descriptor, records["backup"].Descriptor}}, nil
		},
		Validate: func(context.Context, string) error {
			if !frozen {
				t.Error("sweep ran outside freeze")
			}
			return nil
		},
		Check: func(context.Context) error { return nil },
	}
	report, err := store.GC(ctx, opts)
	if err != nil || report.Deleted != 6 || report.RemovedPlacements != 1 || report.Retained != 9 {
		t.Fatalf("GC report=%+v err=%v", report, err)
	}
	for _, key := range []string{"live", "backup"} {
		if got := readObject(t, a, key); !bytes.Equal(got, []byte("bytes for "+key)) {
			t.Fatalf("GC changed root %s", key)
		}
	}
	for _, key := range []string{"orphan", "unreferenced-index"} {
		for _, replica := range records[key].Replicas {
			if _, err := top.nodes[replica.NodeID].b.Stat(ctx, clusterdata.ObjectKey(records[key].Descriptor)); !errors.Is(err, backend.ErrNotFound) {
				t.Fatalf("orphan remains: %s %s %v", key, replica.NodeID, err)
			}
		}
	}
	for _, replica := range prepared.Record.Replicas {
		member, _ := findMember(top.Members(), replica)
		data, err := top.client.Get(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, clusterdata.Transfer{Descriptor: d, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation})
		if err != nil || !bytes.Equal(data, preparedBytes) {
			t.Fatalf("GC removed unpublished prepare: %v", err)
		}
	}
	if _, err := store.GC(ctx, GCOptions{}); err == nil {
		t.Fatal("GC accepted missing freeze and retention capture")
	}
}

func TestGCRejectsGenerationChangeAndResumesBoundedInventory(t *testing.T) {
	top := newMaintenanceTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()
	var descriptors []clusterdata.Descriptor
	for i := 0; i < 4; i++ {
		key := fmt.Sprint(i)
		payload := []byte("garbage " + key)
		if err := store.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		record, _ := store.Lookup(ctx, key)
		descriptors = append(descriptors, record.Descriptor)
		if err := store.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(3 * time.Millisecond)
	calls := 0
	opts := GCOptions{Grace: time.Millisecond, MaxObjects: 1, PageSize: 1, Freeze: func(_ context.Context, fn func() error) error { return fn() }, Roots: func(context.Context) (GCRoots, error) { return GCRoots{Generation: "one"}, nil }, Validate: func(context.Context, string) error {
		calls++
		if calls == 2 {
			return errors.New("authority advanced")
		}
		return nil
	}, Check: func(context.Context) error { return nil }}
	if report, err := store.GC(ctx, opts); !errors.Is(err, ErrGCGenerationChanged) || report.Deleted != 0 {
		t.Fatalf("stale generation swept: %+v %v", report, err)
	}
	for _, descriptor := range descriptors {
		for _, node := range top.nodes {
			if _, err := node.b.Stat(ctx, clusterdata.ObjectKey(descriptor)); err != nil {
				t.Fatal("stale sweep removed bytes")
			}
		}
	}
	opts.Validate = func(context.Context, string) error { return nil }
	deleted := 0
	for i := 0; i < 20; i++ {
		report, err := store.GC(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		deleted += report.Deleted
		if !report.Truncated {
			break
		}
		opts.NodeID, opts.Cursor, opts.PlacementCursor = report.NextNode, report.NextCursor, report.NextPlacement
	}
	if deleted != 12 {
		t.Fatalf("bounded sweep failed to make progress: deleted=%d", deleted)
	}
}

func TestGCConservativelyKeepsOldVolumeCopiesAcrossMetadataRestart(t *testing.T) {
	top := newMaintenanceTopology(t, 4)
	index := filepath.Join(t.TempDir(), "placement.db")
	store := top.Open(t, index)
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()
	want := []byte("canonical content survives rebuilding the same logical volume")
	key, err := chunk.Key(chunk.Hash(want))
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Put(ctx, key, bytes.NewReader(want), int64(len(want))); err != nil {
		t.Fatal(err)
	}
	before, err := store.Lookup(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	oldVolume, err := store.ResolveVolume(ctx, before.DataVolumeID)
	if err != nil {
		t.Fatal(err)
	}
	drain := before.Replicas[0]
	top.mu.Lock()
	for i := range top.members {
		if top.members[i].NodeID == drain.NodeID {
			top.members[i].Draining = true
		}
	}
	top.mu.Unlock()
	opts := MaintenanceOptions{Check: func(context.Context) error { return nil }, VerifyReceipt: func(r clusterdata.Receipt) error {
		key := strings.Repeat(strings.TrimPrefix(r.NodeID, "n")+"r", 32)
		return cluster.VerifyReceipt(key, clusterdata.ReceiptBytes(r), r.Signature)
	}}
	if report, err := store.Rebalance(ctx, opts); err != nil || report.Moved != 1 || report.Copied != 1 {
		t.Fatalf("rebalance report=%+v err=%v", report, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = top.Open(t, index) // Rebuild only from the durable volume authority.
	after, err := store.Lookup(ctx, key)
	if err != nil || after.Reference() != before.Reference() || sameReplicas(after.Replicas, before.Replicas) {
		t.Fatalf("canonical locator changed across migration/restart: before=%+v after=%+v err=%v", before, after, err)
	}
	volume, err := store.ResolveVolume(ctx, before.DataVolumeID)
	if err != nil || volume.Epoch <= oldVolume.Epoch || !sameReplicas(volume.Replicas, after.Replicas) {
		t.Fatalf("durable logical volume not rebuilt: %+v err=%v", volume, err)
	}
	resolved, err := store.ResolveReference(ctx, before.Reference())
	if err != nil || !sameReplicas(resolved.Replicas, after.Replicas) {
		t.Fatalf("old canonical reference did not follow the rebuilt volume: %+v err=%v", resolved, err)
	}
	time.Sleep(3 * time.Millisecond)
	roots := []clusterdata.Descriptor{before.Descriptor}
	gc := GCOptions{Grace: time.Millisecond, MaxObjects: 100, Freeze: func(_ context.Context, fn func() error) error { return fn() }, Roots: func(context.Context) (GCRoots, error) {
		return GCRoots{Generation: "frozen-metadata", Descriptors: roots}, nil
	}, Validate: func(context.Context, string) error { return nil }, Check: func(context.Context) error { return nil }}
	if report, err := store.GC(ctx, gc); err != nil || report.Deleted != 0 || report.Retained != 4 {
		t.Fatalf("descriptor root must retain all four physical copies: %+v err=%v", report, err)
	}
	member, ok := findMember(top.Members(), drain)
	if !ok {
		t.Fatal("old read-plan node disappeared")
	}
	got, err := top.client.Get(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, clusterdata.Transfer{Descriptor: before.Descriptor, NodeID: drain.NodeID, StorageIncarnation: drain.StorageIncarnation})
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("GC invalidated an old read plan after metadata restart: %q err=%v", got, err)
	}
	if got := readObject(t, store, key); !bytes.Equal(got, want) {
		t.Fatal("current route changed canonical bytes")
	}
	roots = nil
	if report, err := store.GC(ctx, gc); err != nil || report.RemovedPlacements != 1 || report.Deleted != 4 {
		t.Fatalf("unrooted canonical content must release every historical copy: %+v err=%v", report, err)
	}
	for id, node := range top.nodes {
		if _, err := node.b.Stat(ctx, clusterdata.ObjectKey(before.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("unrooted copy remains on %s: %v", id, err)
		}
	}
}

// Online GC must be able to prune its own placement rows while the replicated
// deletion fence is active, but never through the ordinary publication gate.
func TestGCPruneUsesSweepAdmissionUnderActiveDeletionFence(t *testing.T) {
	top := newMaintenanceTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()
	payload := []byte("orphan bytes during fence")
	if err := store.Put(ctx, "orphan", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	var sequence atomic.Uint64
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		next, err := prepare(ctx, sequence.Load()+1)
		if err != nil {
			return err
		}
		return store.Apply(ctx, sequence.Add(1), next)
	})
	var ordinary, sweep atomic.Int64
	store.SetAdmission(func(context.Context) error {
		ordinary.Add(1)
		return cm.ErrDeletionFenceActive
	})
	store.SetSweepAdmission(func(context.Context) error {
		sweep.Add(1)
		return nil
	})
	time.Sleep(3 * time.Millisecond)
	report, err := store.GC(ctx, GCOptions{
		Grace: time.Millisecond, MaxObjects: 100, PageSize: 2,
		Freeze: func(_ context.Context, fn func() error) error { return fn() },
		Roots:  func(context.Context) (GCRoots, error) { return GCRoots{Generation: "fenced-gc"}, nil },
		Validate: func(context.Context, string) error {
			return nil
		},
		Check: func(context.Context) error { return nil },
	})
	if err != nil || report.Deleted == 0 || report.RemovedPlacements == 0 {
		t.Fatalf("sweep did not prune under the fence: report=%+v err=%v", report, err)
	}
	if ordinary.Load() != 0 || sweep.Load() == 0 {
		t.Fatalf("ordinary/sweep admission calls=%d/%d", ordinary.Load(), sweep.Load())
	}
	if _, err := store.Lookup(ctx, "orphan"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("orphan placement survived the sweep: %v", err)
	}
}
