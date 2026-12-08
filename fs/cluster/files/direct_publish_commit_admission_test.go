package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils/raft"
)

// This fixture uses actual strict native namespace/placement/writerlease FSMs
// behind a single local weighted voter and authenticated Files/Data HTTP RPCs.
// It is a commit-admission regression, not multi-node or power-loss evidence.
type publishCommitAdmissionFixture struct {
	files     *directFixture
	authority *cm.Authority
	leases    *writerlease.Manager
	namespace *meta.Namespace
	once      atomic.Bool
	hookMu    sync.Mutex
	hook      func(context.Context) error
}

func newPublishCommitAdmissionFixture(t *testing.T) *publishCommitAdmissionFixture {
	t.Helper()
	return newPublishCommitAdmissionFixtureConfigured(t, nil, nil)
}

func newPublishCommitAdmissionFixtureStoreConfigured(t *testing.T, configureConsensus func(*raft.Config), configureServer func(*ServerConfig, *cm.Authority), configureStore func(*clusterstore.Config)) *publishCommitAdmissionFixture {
	t.Helper()
	return newPublishCommitAdmissionFixtureAssembly(t, configureConsensus, configureServer, configureStore)
}

// The optional hooks change only test assembly. The production paths still
// use the registered native FSMs and the authenticated Files/Data transports.
func newPublishCommitAdmissionFixtureConfigured(t *testing.T, configureConsensus func(*raft.Config), configureServer func(*ServerConfig, *cm.Authority)) *publishCommitAdmissionFixture {
	t.Helper()
	return newPublishCommitAdmissionFixtureAssembly(t, configureConsensus, configureServer, nil)
}

func newPublishCommitAdmissionFixtureAssembly(t *testing.T, configureConsensus func(*raft.Config), configureServer func(*ServerConfig, *cm.Authority), configureStore func(*clusterstore.Config)) *publishCommitAdmissionFixture {
	t.Helper()
	fixture := &publishCommitAdmissionFixture{}
	var strict *core.FileSystem
	fixture.files = newDirectFixtureConfigs(t, false, func(cfg *ServerConfig) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		t.Cleanup(cancel)
		directory := t.TempDir()
		a, err := cm.Open(cm.Config{Directory: filepath.Join(directory, "authority"), ClusterID: "publish-commit", NodeID: "meta", PeerNodeID: "raft:publish-commit", Incarnation: "generation", Epoch: 1, Role: cm.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.Close() })
		fixture.authority = a
		base, err := meta.OpenBolt(filepath.Join(directory, "native.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
		if err != nil {
			t.Fatal(err)
		}
		engine, err := replica.NewEngine(base, a, "namespace")
		if err != nil {
			_ = base.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = engine.Close() })
		fixture.leases, err = writerlease.New(a, 32)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Register("placement", cfg.Store.Apply); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark("placement", cfg.Store.AppliedSequence); err != nil {
			t.Fatal(err)
		}
		cfg.Store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
			if _, err := a.Transact(ctx, "placement", prepare); err != nil {
				return err
			}
			if fixture.once.Swap(false) {
				fixture.hookMu.Lock()
				hook := fixture.hook
				fixture.hookMu.Unlock()
				return hook(ctx)
			}
			return nil
		})
		consensus := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: "publish-commit", NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
		if configureConsensus != nil {
			configureConsensus(&consensus)
		}
		if err := raft.Initialize(consensus); err != nil {
			t.Fatal(err)
		}
		if err := a.StartWeightedRaft(ctx, consensus, func(context.Context, cm.Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
		for !a.Status().Active {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
		// Activation callbacks precede weighted Active publication. As in
		// production, fence after Active and before exposing Files admission.
		if _, err := fixture.leases.FenceAll(ctx, "activate native test service"); err != nil {
			t.Fatal(err)
		}
		fixture.namespace, err = meta.OpenNamespace(ctx, engine)
		if err != nil {
			t.Fatal(err)
		}
		encoder, _ := chunk.CPUCodec("raw")
		strict, err = core.New(core.Config{Namespace: fixture.namespace, Chunks: &chunk.Store{Backend: cfg.Store, Codec: encoder}, ChunkSize: 64 << 10, Workers: 1, WriteQueue: 4})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = strict.Close() })
		cfg.FileSystem, cfg.Leases, cfg.Gate = strict, fixture.leases, a.Check
		if configureServer != nil {
			configureServer(cfg, a)
		}
	}, configureStore, "raw")
	fixture.files.core = strict
	return fixture
}

func (f *publishCommitAdmissionFixture) afterNextPublish(hook func(context.Context) error) {
	f.hookMu.Lock()
	f.hook = hook
	f.hookMu.Unlock()
	f.once.Store(true)
}

func TestDirectPublishCommitPreservesNativeAdmissionAfterPublication(t *testing.T) {
	for _, scenario := range []string{"fenced", "CAS", "expired"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			f := newPublishCommitAdmissionFixture(t)
			baseline := bytes.Repeat([]byte{'b'}, 4096)
			opened, err := f.files.client.CreateData(ctx, 1, "native", 0)
			if err != nil {
				t.Fatal(err)
			}
			remote := opened.(*File)
			if _, err := remote.WriteAt(ctx, baseline, 0); err != nil {
				t.Fatal(err)
			}
			// An extension uses the complete inode CAS rather than a range-only
			// CAS. The old body is kept in the candidate full raw window.
			if scenario == "expired" {
				f.files.server.mu.Lock()
				f.files.server.cfg.PlanTTL = writerlease.MinTTL
				f.files.server.mu.Unlock()
			}
			begun, err := remote.call(ctx, "direct.begin", request{Offset: int64(len(baseline)), Size: int64(len(baseline))})
			if err != nil || begun.Direct == nil {
				t.Fatalf("begin: %v", err)
			}
			plan := *begun.Direct
			candidate := append(append([]byte(nil), baseline...), bytes.Repeat([]byte{'n'}, len(baseline))...)
			obj, receipts, err := remote.uploadLeaf(ctx, &plan, candidate, chunk.Hash(candidate), directObject{})
			if err != nil || obj.Existing {
				t.Fatalf("fresh RF3 upload: existing=%t err=%v", obj.Existing, err)
			}
			expected, err := f.namespace.Get(remote.Inode())
			if err != nil {
				t.Fatal(err)
			}
			beforeNamespace := f.authority.Status().DomainApplied["namespace"]
			f.afterNextPublish(func(call context.Context) error {
				switch scenario {
				case "fenced":
					_, err := f.leases.FenceAll(call, "after publication, before native admission")
					return err
				case "CAS":
					mode := uint32(0640)
					if _, err := f.namespace.UpdateAttributes(call, remote.Inode(), meta.AttributeUpdate{Mode: &mode}); err != nil {
						return err
					}
					expected, err = f.namespace.Get(remote.Inode())
					beforeNamespace = f.authority.Status().DomainApplied["namespace"]
					return err
				case "expired":
					// There is deliberately no hidden server renewal between
					// placement and namespace. A slow Publish may exhaust TTL.
					timer := time.NewTimer(time.Until(plan.Expires) + 20*time.Millisecond)
					defer timer.Stop()
					select {
					case <-call.Done():
						return call.Err()
					case <-timer.C:
						return nil
					}
				}
				return errors.New("unknown scenario")
			})
			reply, commitErr := remote.call(ctx, "direct.publish_commit", request{Lease: plan.ID, ObjectID: obj.ID, Receipts: receipts})
			if commitErr == nil {
				t.Fatal("rejected native admission unexpectedly committed")
			}
			if scenario == "fenced" && (!errors.Is(commitErr, syscall.ESTALE) || !strings.Contains(reply.Message, writerlease.ErrStale.Error())) {
				t.Fatalf("native fencing cause lost: reply=%+v err=%v", reply, commitErr)
			}
			if scenario == "CAS" && !strings.Contains(reply.Message, "external file version conflict") {
				t.Fatalf("native CAS cause lost: %+v %v", reply, commitErr)
			}
			after, err := f.namespace.Get(remote.Inode())
			if err != nil || core.ExternalVersion(after) != core.ExternalVersion(expected) {
				t.Fatalf("rejected commit changed mapping: err=%v before=%+v after=%+v", err, expected, after)
			}
			if f.authority.Status().DomainApplied["namespace"] != beforeNamespace {
				t.Fatal("rejected commit advanced namespace watermark")
			}
			key, _ := chunk.Key(chunk.Hash(candidate))
			published, err := f.files.server.cfg.Store.Lookup(ctx, key)
			if err != nil || published.Reference().Hash != chunk.Hash(candidate) {
				t.Fatalf("publication must survive failed namespace commit: err=%v record=%+v", err, published)
			}
			f.files.server.mu.Lock()
			local := f.files.server.leases[plan.ID]
			retained := local != nil && local.objects[obj.ID] != nil && local.objects[obj.ID].published && local.objects[obj.ID].ref == published.Reference()
			f.files.server.mu.Unlock()
			// An expired lease may independently be reaped once this handler
			// releases s.mu. Fenced/CAS failures retain their live plan; the
			// durable publication survives every failed namespace commit.
			if scenario != "expired" && !retained {
				t.Fatal("failed commit dropped original lease or published object")
			}
			if scenario != "expired" {
				if _, err := remote.call(ctx, "direct.abort", request{Lease: plan.ID}); err != nil {
					t.Fatal(err)
				}
			}
			got := make([]byte, len(baseline))
			if n, err := remote.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, baseline) {
				t.Fatalf("baseline changed: n=%d err=%v", n, err)
			}
		})
	}
}

// The Data service has durably accepted each real PUT before its reply waits.
// This forces the caller across RenewAfter while preserving the pre-renewal
// token's validity and leaves the remaining lease/reservation lifetime bounded.
type publishCommitDelayedPUTReplies struct {
	base  http.RoundTripper
	after atomic.Pointer[time.Time]
}

func (d *publishCommitDelayedPUTReplies) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := d.base.RoundTrip(request)
	if err != nil || request.Method != http.MethodPut {
		return response, err
	}
	after := d.after.Load()
	if after == nil {
		return response, nil
	}
	timer := time.NewTimer(time.Until(*after))
	defer timer.Stop()
	select {
	case <-request.Context().Done():
		_ = response.Body.Close()
		return nil, request.Context().Err()
	case <-timer.C:
		return response, nil
	}
}

func TestDirectPublishCommitRenewsAfterAllPUTsJoin(t *testing.T) {
	f := newPublishCommitAdmissionFixture(t)
	f.files.server.mu.Lock()
	f.files.server.cfg.PlanTTL = 4 * time.Second
	f.files.server.mu.Unlock()
	var initial, renewed writerlease.Record
	var mu sync.Mutex
	transport := &publishCommitDelayedPUTReplies{base: http.DefaultTransport}
	client, calls := newPublishCommitClient(t, f.files, false, func(ctx context.Context, method string, raw json.RawMessage, next func() (any, error)) (any, error) {
		result, err := next()
		if err != nil || (method != "direct.begin" && method != "direct.renew") {
			return result, err
		}
		r := result.(reply)
		if r.Direct == nil {
			return result, nil
		}
		record := writerlease.Record{ID: r.Direct.ID, Epoch: r.Direct.LeaseEpoch, Fence: r.Direct.LeaseFence, Expires: r.Direct.Expires}
		mu.Lock()
		if method == "direct.begin" {
			initial = record
		} else {
			renewed = record
		}
		mu.Unlock()
		if method == "direct.begin" {
			after := r.Direct.RenewAfter.Add(20 * time.Millisecond)
			transport.after.Store(&after)
		}
		return result, nil
	})
	client.http = &http.Client{Transport: transport}
	remote := publishCommitFile(t, client, "renew-after-puts")
	calls.reset()
	body := bytes.Repeat([]byte("post-PUT renewable durable lease"), 128)
	if n, err := remote.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("renewed final write n=%d err=%v", n, err)
	}
	calls.requireDirect(t, map[string]int{"direct.begin": 1, "direct.prepare": 1, "direct.renew": 1, "direct.publish_commit": 1})
	mu.Lock()
	old, fresh := initial, renewed
	mu.Unlock()
	if old.ID == "" || old.Epoch == 0 || old.Fence == 0 || fresh.ID != old.ID || fresh.Fence != old.Fence || fresh.Epoch <= old.Epoch || !fresh.Expires.After(old.Expires) {
		t.Fatalf("final renewal did not preserve and advance the exact token: old=%+v fresh=%+v", old, fresh)
	}
	publishCommitReadback(t, f.files, remote.Inode(), body)
}
