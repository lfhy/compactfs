package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

// This regression uses the actual Auth catalog barrier and the original
// Authority admission gate. Its quiesce callback is authMigrationAdmin's
// production callback, not a test implementation of MigrationQuiesceFunc.
func TestAuthMigrationAdminSameCanonicalFenceRetryRealWeightedGate(t *testing.T) {
	root := t.TempDir()
	identity := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "auth-fence-retry",
		NodeID: clusterauth.NodeID, MultiUser: true, Namespaces: map[string]string{"": ""},
		MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 3, Incarnation: "auth-fence-retry-generation",
		Identities: map[string]cluster.Identity{
			"meta-ak":  {Principal: "meta", Roles: []string{"meta"}, SecretAccessKey: strings.Repeat("m", 32)},
			"admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)},
		},
		NodeKeys: map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}},
	}
	directory := filepath.Join(root, "authority")
	a, err := cm.Open(cm.Config{
		Directory: directory, ClusterID: identity.ClusterID, NodeID: "auth-source", PeerNodeID: "raft:auth-source",
		Incarnation: identity.Incarnation, Epoch: identity.AuthEpoch, Role: cm.Follower,
		Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	native, err := clusterauth.NewServer(clusterauth.Config{Identity: identity, StatePath: filepath.Join(root, "auth.db"), Gate: a.Check})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
		if err := native.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := registerAuthAuthority(a, native); err != nil {
		t.Fatal(err)
	}
	rc := raft.Config{
		Directory: filepath.Join(directory, "raft"), ClusterID: identity.ClusterID, NodeID: "auth-source",
		Members:         []raft.Member{{ID: "auth-source", Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(rc); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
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
	if !status.Active || !status.Ready || status.Last == 0 || status.Last != status.Committed || status.Committed != status.Applied {
		t.Fatalf("weighted Auth source did not activate a stable nonempty cut: %+v", status)
	}
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1},
		Source: cm.MigrationCut{
			Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1,
			ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch,
			Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash,
		},
	}
	raw, err := json.Marshal(cm.MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	handler := authMigrationAdmin(a, func() *clusterauth.Server { return native })
	principal := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	if _, err := handler(ctx, cluster.Principal{ID: "reader", Roles: []string{"client"}}, cm.MethodMigrationFence, raw); err == nil {
		t.Fatal("non-admin principal entered Auth migration quiesce")
	} else {
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodePermissionDenied {
			t.Fatalf("non-admin rejection was not permission denied: %v", err)
		}
	}
	if _, exists := a.MigrationFence(); exists {
		t.Fatal("non-admin rejection installed a durable fence")
	}
	value, err := handler(ctx, principal, cm.MethodMigrationFence, raw)
	if err != nil {
		t.Fatalf("initial real Auth quiesce/fence failed: %v", err)
	}
	first, ok := value.(cm.MigrationAdminResult)
	if !ok || !first.Quiesced || first.ProofVersion != cm.MigrationProofVersion || first.StableCut != fence.Source || first.Fence == nil || *first.Fence != fence {
		t.Fatalf("initial response lost exact durable fence/quiesce binding: %#v", value)
	}
	var proof clusterauth.QuiesceProof
	if err := json.Unmarshal(first.QuiesceEvidence, &proof); err != nil || proof.Sequence != status.DomainApplied["auth"] || proof.Incarnation != identity.Incarnation {
		t.Fatalf("initial real Auth proof differs: %+v err=%v", proof, err)
	}
	if err := a.Check(ctx); !errors.Is(err, cm.ErrMigrationFenced) {
		t.Fatalf("initial fence did not retire normal admission: %v", err)
	}
	ordinaryCallback := false
	if err := native.Quiesce(ctx, func() error { ordinaryCallback = true; return nil }); !errors.Is(err, cm.ErrMigrationFenced) || ordinaryCallback {
		t.Fatalf("ordinary Quiesce bypassed fenced admission: callback=%t err=%v", ordinaryCallback, err)
	}
	if _, err := native.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "must-stay-fenced"}); !errors.Is(err, cm.ErrMigrationFenced) {
		t.Fatalf("ordinary mutation bypassed fenced admission: %v", err)
	}
	canceled, stopCanceled := context.WithCancel(ctx)
	stopCanceled()
	if _, err := handler(canceled, principal, cm.MethodMigrationFence, raw); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled migration fence entered callback: %v", err)
	}
	t.Logf("first real Auth fence: seq=%d quiesced=%t source=%+v", proof.Sequence, first.Quiesced, first.StableCut)
	value, err = handler(ctx, principal, cm.MethodMigrationFence, raw)
	if err != nil {
		t.Fatalf("same canonical real Auth fence retry must return renewed quiesce evidence: %v", err)
	}
	retry, ok := value.(cm.MigrationAdminResult)
	if !ok || !retry.Quiesced || retry.StableCut != fence.Source || retry.Fence == nil || *retry.Fence != fence {
		t.Fatalf("retry response lost original fence/cut: %#v", value)
	}
	var retryProof clusterauth.QuiesceProof
	if err := json.Unmarshal(retry.QuiesceEvidence, &retryProof); err != nil || retryProof != proof {
		t.Fatalf("retry Auth proof changed: first=%+v retry=%+v err=%v", proof, retryProof, err)
	}
	if err := a.Check(ctx); !errors.Is(err, cm.ErrMigrationFenced) {
		t.Fatalf("evidence retry reopened normal admission: %v", err)
	}
	changed := fence
	changed.MigrationID = strings.Repeat("d", 32)
	changedRaw, err := json.Marshal(cm.MigrationFenceRequest{Fence: changed})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(ctx, principal, cm.MethodMigrationFence, changedRaw); err == nil {
		t.Fatal("different canonical Auth fence was accepted")
	} else {
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
			t.Fatalf("different fence rejection was not conflict: %v", err)
		}
	}
	if after, exists := a.MigrationFence(); !exists || after != fence {
		t.Fatalf("refused fence changed durable identity: %+v exists=%t", after, exists)
	}
	if err := a.Check(ctx); !errors.Is(err, cm.ErrMigrationFenced) {
		t.Fatalf("negative controls reopened ordinary admission: %v", err)
	}
	// A persisted fence is not a fresh consensus proof. Reopen the exact owned
	// disks without starting weighted Raft: ordinary Check still returns the
	// exact fence sentinel, but the migration callback must refuse admission.
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := native.Close(ctx); err != nil {
		t.Fatal(err)
	}
	a, err = cm.Open(cm.Config{Directory: directory, ClusterID: identity.ClusterID, NodeID: "auth-source", PeerNodeID: "raft:auth-source",
		Incarnation: identity.Incarnation, Epoch: identity.AuthEpoch, Role: cm.Follower,
		Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	native, err = clusterauth.NewServer(clusterauth.Config{Identity: identity, StatePath: filepath.Join(root, "auth.db"), Gate: a.Check})
	if err != nil {
		t.Fatal(err)
	}
	if err := registerAuthAuthority(a, native); err != nil {
		t.Fatal(err)
	}
	if err := a.Check(ctx); err != cm.ErrMigrationFenced {
		t.Fatalf("reopened unavailable-runtime fixture lost exact gate sentinel: %v", err)
	}
	handler = authMigrationAdmin(a, func() *clusterauth.Server { return native })
	value, err = handler(ctx, principal, cm.MethodMigrationFence, raw)
	var unavailable *cluster.RPCError
	if !errors.As(err, &unavailable) || unavailable.Code != cluster.CodeUnavailable {
		t.Fatalf("local durable fence was accepted without started consensus: result=%#v err=%v", value, err)
	}
	if proof, ok := value.(cm.MigrationAdminResult); ok && proof.Quiesced {
		t.Fatalf("unstarted consensus returned quiesce evidence: %+v", proof)
	}
	if after, exists := a.MigrationFence(); !exists || after != fence {
		t.Fatalf("unavailable-runtime retry changed durable fence: %+v exists=%t", after, exists)
	}
	ordinaryCallback = false
	if err := native.Quiesce(ctx, func() error { ordinaryCallback = true; return nil }); err != cm.ErrMigrationFenced || ordinaryCallback {
		t.Fatalf("ordinary Quiesce bypassed reopened fenced admission: callback=%t err=%v", ordinaryCallback, err)
	}
}

func TestAuthMigrationAdminMigrationQuiesceRejectsWeightedFollower(t *testing.T) {
	root := t.TempDir()
	identity := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "auth-fence-follower", NodeID: clusterauth.NodeID,
		MultiUser: true, Namespaces: map[string]string{"": ""}, MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1",
		AuthEpoch: 3, Incarnation: "auth-fence-follower-generation",
		Identities: map[string]cluster.Identity{"admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}},
		NodeKeys:   map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}},
	}
	directory := filepath.Join(root, "authority")
	a, err := cm.Open(cm.Config{Directory: directory, ClusterID: identity.ClusterID, NodeID: "auth-follower", PeerNodeID: "raft:auth-follower",
		Incarnation: identity.Incarnation, Epoch: identity.AuthEpoch, Role: cm.Follower,
		Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	native, err := clusterauth.NewServer(clusterauth.Config{Identity: identity, StatePath: filepath.Join(root, "auth.db"), Gate: a.Check})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close(); _ = native.Close(context.Background()) })
	if err := registerAuthAuthority(a, native); err != nil {
		t.Fatal(err)
	}
	// The local real voter never campaigns. A distinct remote member remains
	// eligible in the immutable configuration; its control endpoint is offline.
	// No peer success, quorum response or synthetic Authority status is injected.
	rc := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: identity.ClusterID, NodeID: "auth-follower",
		Members:         []raft.Member{{ID: "auth-follower", Weight: 1, Priority: 0}, {ID: "offline-candidate", Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	rc.Call = func(ctx context.Context, _ string, _ raft.Request) (raft.Response, error) {
		connection, err := (&net.Dialer{}).DialContext(ctx, "tcp", "127.0.0.1:1")
		if err != nil {
			return raft.Response{}, err
		}
		_ = connection.Close()
		return raft.Response{}, errors.New("offline candidate has no fixture RPC endpoint")
	}
	if err := raft.Initialize(rc); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.StartWeightedRaft(ctx, rc, func(context.Context, cm.Status) error { return errors.New("non-campaigning voter activated") }); err != nil {
		t.Fatal(err)
	}
	status := a.Status()
	if status.Role != cm.Follower || status.Active {
		t.Fatalf("fixture is not a real inactive weighted follower: %+v", status)
	}
	fence := cm.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1},
		Source: cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: status.ClusterID,
			NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch}}
	raw, err := json.Marshal(cm.MigrationFenceRequest{Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	handler := authMigrationAdmin(a, func() *clusterauth.Server { return native })
	_, err = handler(ctx, cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationFence, raw)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("weighted follower did not refuse migration admission: %v", err)
	}
	if _, exists := a.MigrationFence(); exists {
		t.Fatal("follower refusal installed a durable fence")
	}
	if _, err := native.QuiesceProof(); !errors.Is(err, clusterauth.ErrQuiesceProofUnavailable) {
		t.Fatalf("follower refusal leaked callback-scoped Auth proof: %v", err)
	}
}

func TestAuthAuthorityMigrationQuiesceRejectsEveryNonExactFenceGateError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "custom-denial", err: errors.New("native catalog admission denied")},
		{name: "not-leader", err: cm.ErrNotLeader},
		{name: "closed", err: cm.ErrClosed},
		{name: "deadline", err: context.DeadlineExceeded},
		{name: "wrapped-fence", err: fmt.Errorf("wrapped: %w", cm.ErrMigrationFenced)},
		{name: "joined-fence-denial", err: errors.Join(cm.ErrMigrationFenced, errors.New("independent guard denied"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity := cluster.Config{Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "auth-migration-gate", NodeID: clusterauth.NodeID,
				MultiUser: true, Namespaces: map[string]string{"": ""}, MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1",
				AuthEpoch: 3, Incarnation: "auth-migration-gate-generation",
				Identities: map[string]cluster.Identity{"admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}},
				NodeKeys:   map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}}
			native, err := clusterauth.NewServer(clusterauth.Config{Identity: identity, StatePath: filepath.Join(t.TempDir(), "auth.db"), Gate: func(context.Context) error { return tc.err }})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = native.Close(context.Background()) })
			called := false
			if err := native.QuiesceForAuthorityMigration(t.Context(), func() error { called = true; return nil }); err != tc.err || called {
				t.Fatalf("non-exact migration gate error bypassed: got=%v want=%v callback=%t", err, tc.err, called)
			}
			if _, err := native.QuiesceProof(); !errors.Is(err, clusterauth.ErrQuiesceProofUnavailable) {
				t.Fatalf("refused migration quiesce leaked proof: %v", err)
			}
		})
	}
}
