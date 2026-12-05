package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

// This real native Auth/RPC fixture exercises serving admission and original
// role checks. The toggled operator policy is not a conversion/quorum proof.
func TestAuthServingOrdinaryRPCHealthAndAuthenticatedControl(t *testing.T) {
	var held, unavailable atomic.Bool
	held.Store(true)
	var fresh, internal atomic.Int64
	admit := authServingAdmission(func(context.Context) error {
		if held.Load() {
			return cm.ErrFirstStartServingHeld
		}
		return nil
	}, func(context.Context) error {
		fresh.Add(1)
		if unavailable.Load() {
			return cm.ErrNotReady
		}
		return nil
	})
	identity := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "auth-serving", NodeID: clusterauth.NodeID,
		MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 1, Incarnation: "auth-serving-generation",
		Identities: map[string]cluster.Identity{
			"meta":  {Principal: "meta", Roles: []string{"meta"}, SecretAccessKey: strings.Repeat("m", 32)},
			"admin": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)},
		},
		NodeKeys: map[string]cluster.NodeKeys{"data": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}},
	}
	native, err := clusterauth.NewServer(clusterauth.Config{Identity: identity, StatePath: filepath.Join(t.TempDir(), "auth.db"), Gate: admit,
		Other: func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
			internal.Add(1)
			return struct{}{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(clusterauth.ControlPath, native)
	mux.HandleFunc("/healthz", authServingHealth(admit))
	h := httptest.NewServer(mux)
	t.Cleanup(func() { _ = native.Close(context.Background()); h.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dial := func(key, secret string) *cluster.RPCClient {
		t.Helper()
		client, err := cluster.DialRPC(ctx, h.URL+clusterauth.ControlPath, cluster.RPCClientConfig{ClusterID: identity.ClusterID, NodeID: clusterauth.NodeID, AccessKeyID: key, SecretAccessKey: secret})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	meta, admin := dial("meta", strings.Repeat("m", 32)), dial("admin", strings.Repeat("a", 32))
	health := func(want int) {
		t.Helper()
		r, err := h.Client().Get(h.URL + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		_ = r.Body.Close()
		if r.StatusCode != want {
			t.Fatalf("Auth health=%d want=%d", r.StatusCode, want)
		}
	}
	for _, tc := range []struct {
		client *cluster.RPCClient
		method string
	}{
		{meta, "catalog.list"}, {meta, "identity.lookup"}, {meta, "token.issue"}, {admin, "namespace.create"}, {admin, "key.list"},
	} {
		var result any
		if err := tc.client.Call(ctx, tc.method, struct{}{}, &result); err == nil || !strings.Contains(err.Error(), cm.ErrFirstStartServingHeld.Error()) {
			t.Fatalf("held %s entered ordinary Auth: %v", tc.method, err)
		}
	}
	health(http.StatusServiceUnavailable)
	if fresh.Load() != 0 || internal.Load() != 0 {
		t.Fatalf("held ordinary service crossed policy: fresh=%d internal=%d", fresh.Load(), internal.Load())
	}
	for _, tc := range []struct {
		client  *cluster.RPCClient
		method  string
		allowed bool
	}{
		{admin, cm.MethodMigrationStatus, true}, {admin, cm.MethodMigrationOperationBegin, true}, {admin, cm.MethodMigrationOperationEnd, true}, {meta, cm.MethodMigrationOperationBegin, false}, {meta, cm.MethodMigrationStatus, false},
		{meta, "authority.raft", true}, {admin, "authority.raft", false},
	} {
		var result any
		err := tc.client.Call(ctx, tc.method, struct{}{}, &result)
		if tc.allowed && err != nil {
			t.Fatalf("held authenticated control %s rejected: %v", tc.method, err)
		}
		if !tc.allowed {
			var rpcErr *cluster.RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodePermissionDenied {
				t.Fatalf("held control %s lost role check: %v", tc.method, err)
			}
		}
	}
	if internal.Load() != 4 || fresh.Load() != 0 {
		t.Fatalf("control bypass widened: internal=%d fresh=%d", internal.Load(), fresh.Load())
	}
	held.Store(false)
	var catalog []clusterauth.NamespacePolicy
	if err := meta.Call(ctx, "catalog.list", struct{}{}, &catalog); err != nil || fresh.Load() == 0 {
		t.Fatalf("authorized Auth lost fresh admission: catalog=%+v fresh=%d err=%v", catalog, fresh.Load(), err)
	}
	health(http.StatusOK)
	unavailable.Store(true)
	if err := meta.Call(ctx, "catalog.list", struct{}{}, &catalog); err == nil {
		t.Fatal("operator authorization substituted for unavailable quorum")
	}
	health(http.StatusServiceUnavailable)
}

func TestAuthServingMigrationQuiescePreservesFreshAuthorityGate(t *testing.T) {
	root := t.TempDir()
	identity := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "auth-serving-quiesce", NodeID: clusterauth.NodeID,
		MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 1, Incarnation: "auth-serving-quiesce-generation",
		Identities: map[string]cluster.Identity{"admin": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}},
		NodeKeys:   map[string]cluster.NodeKeys{"data": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}},
	}
	directory := filepath.Join(root, "authority")
	a, err := cm.Open(cm.Config{Directory: directory, ClusterID: identity.ClusterID, NodeID: "auth-source", PeerNodeID: "raft:auth-source", Incarnation: identity.Incarnation, Epoch: 1, Role: cm.Follower, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var denyFresh atomic.Bool
	admit := authServingAdmission(func(context.Context) error { return cm.ErrFirstStartServingHeld }, func(ctx context.Context) error {
		if denyFresh.Load() {
			return cm.ErrNotReady
		}
		return a.Check(ctx)
	})
	var adminHandler cluster.RPCHandler
	native, err := clusterauth.NewServer(clusterauth.Config{Identity: identity, StatePath: filepath.Join(root, "auth.db"), Gate: admit,
		Other: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			return adminHandler(ctx, p, method, raw)
		},
	})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	adminHandler = authMigrationAdmin(a, func() *clusterauth.Server { return native })
	h := httptest.NewServer(native)
	t.Cleanup(func() { _ = a.Close(); _ = native.Close(context.Background()); h.Close() })
	if err := registerAuthAuthority(a, native); err != nil {
		t.Fatal(err)
	}
	rc := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: identity.ClusterID, NodeID: "auth-source", Members: []raft.Member{{ID: "auth-source", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(rc); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := a.StartWeightedRaft(ctx, rc, func(ctx context.Context, _ cm.Status) error {
		seed, err := native.ReplicationSeed(ctx)
		if err != nil {
			return err
		}
		return a.Bootstrap(ctx, "auth", seed)
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	status := a.Status()
	if !status.Active || status.Last == 0 || status.Last != status.Committed || status.Committed != status.Applied {
		t.Fatalf("held policy blocked internal activation: %+v", status)
	}
	client, err := cluster.DialRPC(ctx, h.URL+clusterauth.ControlPath, cluster.RPCClientConfig{ClusterID: identity.ClusterID, NodeID: clusterauth.NodeID, AccessKeyID: "admin", SecretAccessKey: strings.Repeat("a", 32)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var ignored any
	if err := client.Call(ctx, "catalog.list", struct{}{}, &ignored); err == nil || !strings.Contains(err.Error(), cm.ErrFirstStartServingHeld.Error()) {
		t.Fatalf("held ordinary RPC admitted: %v", err)
	}
	fence := cm.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1, MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32), Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1}, Source: cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch, Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash}}
	denyFresh.Store(true)
	if err := client.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: fence}, &ignored); err == nil {
		t.Fatal("authenticated migration quiesce skipped unavailable original gate")
	}
	if _, exists := a.MigrationFence(); exists {
		t.Fatal("refused quiesce installed fence")
	}
	denyFresh.Store(false)
	var result cm.MigrationAdminResult
	if err := client.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: fence}, &result); err != nil || !result.Quiesced || result.Fence == nil || *result.Fence != fence {
		t.Fatalf("held authenticated quiesce/fence unavailable: result=%+v err=%v", result, err)
	}
	if err := client.Call(ctx, "catalog.list", struct{}{}, &ignored); err == nil || !strings.Contains(err.Error(), cm.ErrFirstStartServingHeld.Error()) {
		t.Fatalf("migration control opened ordinary RPC: %v", err)
	}
	called := false
	if err := native.Quiesce(ctx, func() error { called = true; return nil }); !errors.Is(err, cm.ErrFirstStartServingHeld) || called {
		t.Fatalf("ordinary quiesce obtained internal bypass: called=%t err=%v", called, err)
	}
}
