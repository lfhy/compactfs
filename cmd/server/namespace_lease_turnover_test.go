package server

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils/raft"
)

// Exercise the actual shared namespace assembly and dynamic account opener,
// native namespace engine, weighted lease manager and authenticated Files RPC.
// No Data upload is needed to prove exact completed-plan ownership handoff.
func TestNamespaceLeaseTurnoverDefaultAndDynamicShareGenerationManager(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dir, _, auth, authHTTP := authManageFixture(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	metadataPath := filepath.Join(root, "namespace.db")
	options, flags, err := storage.Flags("namespace-turnover", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"--config=", "--metadata", metadataPath, "--cache", filepath.Join(root, "cache"), "--cache-bytes", "1MiB", "--writeback-bytes", "512KiB", "--chunk-size", "4KiB", "--codec", "raw", "--worker-mode", "local", "--metadata-backup=false", "--read-ahead", "0", "--read-cache-bytes", "0", "--workers", "1"}); err != nil {
		t.Fatal(err)
	}
	command := &Command{storage: options, compression: bindClusterCompressionFlags(flags, false), externalAuth: true, authServer: authHTTP.URL}
	tickets, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: cfg.ClusterID, AuthEpoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation, Nodes: cfg.NodeKeys})
	if err != nil {
		t.Fatal(err)
	}
	registry, _ := cluster.NewRegistry(time.Minute)
	data, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()
	store, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(root, "placement.db"), Client: data, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	a, err := cm.Open(cm.Config{Directory: filepath.Join(root, "authority"), ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, PeerNodeID: "raft:" + cfg.ClusterID, Incarnation: cfg.Incarnation, Epoch: 1, Role: cm.Follower, Weighted: true})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	base, err := meta.OpenBolt(metadataPath, meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := replica.NewEngine(base, a, "namespace")
	if err != nil {
		base.Close()
		t.Fatal(err)
	}
	defer engine.Close()
	if err := a.Register("placement", store.Apply); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterWatermark("placement", store.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	leases, err := writerlease.New(a, 128)
	if err != nil {
		t.Fatal(err)
	}
	consensus := raft.Config{Directory: filepath.Join(root, "raft"), ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, Members: []raft.Member{{ID: cfg.MetaNodeID, Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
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
		case <-time.After(time.Millisecond):
		}
	}
	if _, err := leases.FenceAll(ctx, "namespace generation opened"); err != nil {
		t.Fatal(err)
	}
	state := a.Status()
	scope := metaNamespaceScope(a, state, leases, true)
	wantEpoch := fmt.Sprintf("%s/%d/%d/%d", state.Incarnation, state.Epoch, state.Term, state.Activation)
	if scope.authority != a || scope.metadataCacheEpoch() != wantEpoch || scope.directCommitAdmission(ctx) != nil || scope.createLeaseAdmission == nil || scope.createLeaseAdmission(ctx) != nil || scope.acquireAfterRelease == nil {
		t.Fatal("weighted scope lost its manager or immutable Authority generation")
	}
	for _, engineID := range []cm.EngineID{cm.EngineHashiCorpRaft, cm.EnginePairedAuthority} {
		engineConfig := cm.Config{Engine: engineID, Weighted: false}
		fallback := metaNamespaceScope(a, state, leases, engineConfig.Weighted)
		if fallback.acquireAfterRelease != nil {
			t.Fatalf("%s silently enabled weighted-only lease handoff", engineID)
		}
	}
	stale := state
	stale.Activation++
	if err := metaNamespaceScope(a, stale, leases, true).directCommitAdmission(ctx); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("namespace scope lost captured native generation admission: %v", err)
	}
	if err := metaNamespaceScope(a, stale, leases, true).createLeaseAdmission(ctx); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("namespace scope lost captured create generation admission: %v", err)
	}
	events := make(chan string, 128)
	combined := scope.acquireAfterRelease
	scope.acquireAfterRelease = func(ctx context.Context, req writerlease.Request, records []writerlease.Record) (writerlease.Record, error) {
		if len(records) == 0 || records[0].NamespaceID != req.NamespaceID || scope.metadataCacheEpoch() != wantEpoch {
			return writerlease.Record{}, errors.New("namespace callback crossed manager/generation scope")
		}
		old := records[0]
		if err := leases.Validate(ctx, old); err != nil {
			return writerlease.Record{}, fmt.Errorf("callback did not borrow this manager's current exact token: %w", err)
		}
		record, err := combined(ctx, req, records)
		if err == nil {
			if validate := leases.Validate(ctx, record); validate != nil || !errors.Is(leases.Validate(ctx, old), writerlease.ErrStale) {
				return record, fmt.Errorf("combined manager result lost exact old/new ownership: %v", validate)
			}
			events <- req.NamespaceID
		}
		return record, err
	}
	generation := metaServiceGeneration{authority: a, expected: state}
	services, err := command.openNamespaceServices(ctx, cfg, engine, store, tickets, registry, auth.Issue, nil, auth.Lookup, cfg.Identities, registry.Handle, generation.Gate, leases, true, scope)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := services.Close(); err != nil {
			t.Error(err)
		}
	}()
	httpServer := httptest.NewServer(services.Files)
	defer httpServer.Close()
	// Create the child after the opener captured scope, so the test covers the
	// lazy namespace closure rather than only the initial configured services.
	policy, err := auth.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "turnover-dynamic"})
	if err != nil {
		t.Fatal(err)
	}
	for _, namespaceID := range []string{"", policy.ID} {
		key, err := auth.CreateKey(ctx, clusterauth.KeyRequest{NamespaceID: namespaceID, Principal: "turnover-client-" + namespaceID, Roles: []string{"client"}})
		if err != nil {
			t.Fatal(err)
		}
		rpc, err := cluster.DialRPC(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/v1/control", cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, AccessKeyID: key.AccessKeyID, SecretAccessKey: key.SecretAccessKey})
		if err != nil {
			t.Fatal(err)
		}
		defer rpc.Close()
		session, _ := cluster.NewSecret()
		call := func(method string, args map[string]any) namespaceTurnoverReply {
			t.Helper()
			args["session"] = session
			var result namespaceTurnoverReply
			if err := rpc.Call(ctx, method, args, &result); err != nil || result.Errno != 0 {
				t.Fatalf("%s namespace=%q errno=%d message=%s transport=%v", method, namespaceID, result.Errno, result.Message, err)
			}
			return result
		}
		volume := call("volume", map[string]any{})
		if volume.Volume == nil || volume.Volume.NamespaceID != namespaceID {
			t.Fatal("raw RPC routed to a different namespace")
		}
		observed := false
		for i := 0; i < 24 && !observed; i++ {
			file := call("create_data", map[string]any{"parent": 1, "name": fmt.Sprintf("exact-%d", i)})
			plan := call("direct.begin", map[string]any{"handle": file.Handle, "size": 1})
			if plan.Direct == nil {
				t.Fatal("assembly did not enable durable direct plans")
			}
			call("direct.abort", map[string]any{"handle": file.Handle, "lease": plan.Direct.ID})
			select {
			case got := <-events:
				if got != namespaceID {
					t.Fatalf("callback scope namespace=%q want=%q", got, namespaceID)
				}
				observed = true
			default:
			}
		}
		if !observed {
			t.Fatalf("default/dynamic namespace %q never used the captured combined manager", namespaceID)
		}
	}
}

type namespaceTurnoverReply struct {
	Errno   uint32                `json:"errno"`
	Message string                `json:"message"`
	Handle  string                `json:"handle"`
	Volume  *clusterfs.VolumeInfo `json:"volume"`
	Direct  *struct {
		ID string `json:"id"`
	} `json:"direct"`
}
