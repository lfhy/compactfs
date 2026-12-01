package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
)

type postCommitSyncPeer struct {
	mu     sync.Mutex
	client *cluster.RPCClient
}

type postCommitSyncNode struct {
	root      string
	authority *clustermeta.Authority
	base      *blockingBoltEngine
	engine    *Engine
}

// postCommitSyncCluster uses the production authenticated WebSocket RPC and
// actual weighted Raft nodes. Only the native Sync fault wrapper is synthetic;
// every successful Sync still reaches the real Bolt database.
type postCommitSyncCluster struct {
	t       *testing.T
	ctx     context.Context
	cancel  context.CancelFunc
	nodes   map[string]*postCommitSyncNode
	servers map[string]*httptest.Server
	rpc     map[string]*cluster.RPCServer
	peers   map[string]*postCommitSyncPeer
	mu      sync.Mutex
	rounds  map[string]map[string]bool
}

func newPostCommitSyncCluster(t *testing.T) (*postCommitSyncCluster, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	c := &postCommitSyncCluster{
		t: t, ctx: ctx, cancel: cancel, nodes: map[string]*postCommitSyncNode{},
		servers: map[string]*httptest.Server{}, rpc: map[string]*cluster.RPCServer{},
		peers: map[string]*postCommitSyncPeer{}, rounds: map[string]map[string]bool{},
	}
	const clusterID = "post-commit-sync"
	const testSecret = "post-commit-sync-fixture-secret-32-bytes"
	members := []raft.Member{{ID: "a", Weight: 1, Priority: 10}, {ID: "b", Weight: 1, Priority: 1}, {ID: "c", Weight: 1, Priority: 1}}
	keys := map[string]cluster.Identity{}
	for _, member := range members {
		keys[member.ID] = cluster.Identity{Principal: member.ID, SecretAccessKey: testSecret, Roles: []string{"meta"}}
	}
	t.Cleanup(func() {
		cancel()
		// Stop and join consensus/Apply before closing any borrowed native DB.
		for _, node := range c.nodes {
			if err := node.authority.Close(); err != nil {
				t.Error(err)
			}
		}
		for _, peer := range c.peers {
			peer.mu.Lock()
			if peer.client != nil {
				_ = peer.client.Close()
			}
			peer.mu.Unlock()
		}
		for id, server := range c.rpc {
			closeCtx, stop := context.WithTimeout(context.Background(), time.Second)
			if err := server.Close(closeCtx); err != nil {
				t.Error(err)
			}
			stop()
			c.servers[id].Close()
		}
		for _, node := range c.nodes {
			if err := node.engine.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	root := t.TempDir()
	for _, member := range members {
		id := member.ID
		nodeRoot := filepath.Join(root, id)
		authority, err := clustermeta.Open(clustermeta.Config{
			Directory: filepath.Join(nodeRoot, "authority"), ClusterID: clusterID,
			NodeID: id, PeerNodeID: "raft:" + clusterID, Incarnation: "generation", Epoch: 1,
			Role: clustermeta.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		bolt, err := meta.OpenBolt(filepath.Join(nodeRoot, "namespace.db"), meta.BoltOptions{
			SyncPolicy: meta.SyncInterval, SyncInterval: time.Hour,
		})
		if err != nil {
			_ = authority.Close()
			t.Fatal(err)
		}
		base := &blockingBoltEngine{BoltEngine: bolt}
		engine, err := NewEngine(base, authority, "namespace")
		if err != nil {
			_ = bolt.Close()
			_ = authority.Close()
			t.Fatal(err)
		}
		c.nodes[id] = &postCommitSyncNode{root: nodeRoot, authority: authority, base: base, engine: engine}
		c.rounds[id] = map[string]bool{}
		server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
			ClusterID: clusterID, NodeID: id, Keys: keys, MaxMessageBytes: 16 << 20,
			Handler: func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
				return authority.HandleRPC(ctx, principal, method, raw)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.Handle("/v1/control", server)
		c.rpc[id], c.servers[id] = server, httptest.NewServer(mux)
		for _, other := range members {
			if id != other.ID {
				c.peers[id+":"+other.ID] = &postCommitSyncPeer{}
			}
		}
	}
	for _, member := range members {
		id := member.ID
		node := c.nodes[id]
		cfg := raft.Config{
			Directory: filepath.Join(node.root, "raft"), ClusterID: clusterID, NodeID: id, Members: members,
			ElectionTimeout: 300 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond, RPCTimeout: 200 * time.Millisecond,
		}
		if err := raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		cfg.Call = func(ctx context.Context, target string, request raft.Request) (raft.Response, error) {
			peer := c.peers[id+":"+target]
			peer.mu.Lock()
			defer peer.mu.Unlock()
			if peer.client == nil {
				client, err := cluster.DialRPC(ctx, c.servers[target].URL+"/v1/control", cluster.RPCClientConfig{
					ClusterID: clusterID, NodeID: target, AccessKeyID: id, SecretAccessKey: testSecret, MaxMessageBytes: 16 << 20,
				})
				if err != nil {
					return raft.Response{}, err
				}
				peer.client = client
			}
			if request.Operation == "append" && request.ReadID != "" && len(request.Entries) == 0 {
				c.mu.Lock()
				c.rounds[id][request.ReadID] = true
				c.mu.Unlock()
			}
			var response raft.Response
			err := peer.client.Call(ctx, "authority.raft", request, &response)
			if err != nil {
				// A quorum may cancel the slower in-flight RPC. Keep the live
				// multiplexed connection, matching the production Raft peer.
				select {
				case <-peer.client.Done():
					peer.client = nil
				default:
				}
			}
			return response, err
		}
		if err := node.authority.StartWeightedRaft(ctx, cfg, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		for id, node := range c.nodes {
			if node.authority.Status().Active {
				return c, id
			}
		}
		select {
		case <-deadline.C:
			t.Fatal("authenticated three-node Authority never became active")
		case <-ticker.C:
		}
	}
}

func (c *postCommitSyncCluster) readRounds(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.rounds[id])
}

func newPostCommitSyncScopedEngine(t *testing.T, engine meta.Engine) meta.Engine {
	t.Helper()
	scoped, err := meta.Scope(engine, "team")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := scoped.(meta.PostCommitSyncer); !ok {
		t.Fatal("Scope hid the replica post-commit Sync capability")
	}
	return scoped
}

func postCommitSyncUpdate(ctx context.Context, engine meta.Engine, value string) error {
	return engine.Update(ctx, func(tx meta.Tx) error {
		return tx.Put([]byte("post-commit"), []byte("key"), []byte(value))
	})
}

func TestPostCommitRangeConfirmationSkipsFreshReadAndNativeSync(t *testing.T) {
	c, id := newPostCommitSyncCluster(t)
	node := c.nodes[id]
	scoped := newPostCommitSyncScopedEngine(t, node.engine)
	var proof *clustermeta.PostCommitProof
	beforeRounds, beforeSyncs := c.readRounds(id), node.base.syncs.Load()
	results, proof, err := node.authority.TransactBatchWithPostCommitProof(c.ctx, func(call context.Context, _ uint64) ([]clustermeta.DomainPayload, error) {
		payload, err := meta.PrepareReplication(call, node.base, func(tx meta.Tx) error {
			return tx.Put([]byte("post-commit-range"), []byte("key"), []byte("value"))
		})
		if err != nil {
			return nil, err
		}
		return []clustermeta.DomainPayload{{Domain: "namespace", Payload: payload}}, nil
	})
	if err != nil || proof == nil || len(results) != 1 {
		t.Fatalf("range results=%+v proof=%t err=%v", results, proof != nil, err)
	}
	defer proof.Revoke()
	if got := node.base.syncs.Load() - beforeSyncs; got != 1 {
		t.Fatalf("range native Apply Sync calls=%d want=1", got)
	}
	beforeRounds, beforeSyncs = c.readRounds(id), node.base.syncs.Load()
	capability, ok := scoped.(meta.PostCommitRangeSyncer)
	if !ok {
		t.Fatal("scoped replica did not expose exact-range confirmation")
	}
	used, err := capability.ConfirmPostCommitRange(c.ctx, proof, results[0].Sequence)
	if err != nil || !used {
		t.Fatalf("exact range confirmation used=%t err=%v", used, err)
	}
	if got := c.readRounds(id) - beforeRounds; got != 0 {
		t.Fatalf("exact range confirmation read rounds=%d want=0", got)
	}
	if got := node.base.syncs.Load() - beforeSyncs; got != 0 {
		t.Fatalf("exact range confirmation native Sync calls=%d want=0", got)
	}
	if used, err := capability.ConfirmPostCommitRange(c.ctx, proof, results[0].Sequence); err != nil || used {
		t.Fatalf("one-use range proof repeated used=%t err=%v", used, err)
	}
}

func TestPostCommitRangeConfirmationStaleProofNeedsCallerFallback(t *testing.T) {
	c, id := newPostCommitSyncCluster(t)
	node := c.nodes[id]
	scoped := newPostCommitSyncScopedEngine(t, node.engine)
	results, proof, err := node.authority.TransactBatchWithPostCommitProof(c.ctx, func(call context.Context, _ uint64) ([]clustermeta.DomainPayload, error) {
		payload, err := meta.PrepareReplication(call, node.base, func(tx meta.Tx) error {
			return tx.Put([]byte("post-commit-range-stale"), []byte("key"), []byte("value"))
		})
		if err != nil {
			return nil, err
		}
		return []clustermeta.DomainPayload{{Domain: "namespace", Payload: payload}}, nil
	})
	if err != nil || proof == nil || len(results) != 1 {
		t.Fatalf("range results=%+v proof=%t err=%v", results, proof != nil, err)
	}
	defer proof.Revoke()
	if err := postCommitSyncUpdate(c.ctx, scoped, "later mutation"); err != nil {
		t.Fatal(err)
	}
	beforeRounds, beforeSyncs := c.readRounds(id), node.base.syncs.Load()
	capability := scoped.(meta.PostCommitRangeSyncer)
	if used, err := capability.ConfirmPostCommitRange(c.ctx, proof, results[0].Sequence); err != nil || used {
		t.Fatalf("stale range proof used=%t err=%v", used, err)
	}
	if got := c.readRounds(id) - beforeRounds; got != 0 {
		t.Fatalf("stale confirmation performed %d implicit read rounds", got)
	}
	if got := node.base.syncs.Load() - beforeSyncs; got != 0 {
		t.Fatalf("stale confirmation performed %d implicit native Sync calls", got)
	}
}

func TestPostCommitSyncOmitsOneAuthenticatedReadRoundAndKeepsNativeSync(t *testing.T) {
	c, id := newPostCommitSyncCluster(t)
	node := c.nodes[id]
	scoped := newPostCommitSyncScopedEngine(t, node.engine)
	for _, useProof := range []bool{false, true} {
		t.Run(fmt.Sprintf("proof=%t", useProof), func(t *testing.T) {
			ctx := c.ctx
			if useProof {
				var finish func()
				ctx, finish = scoped.(meta.PostCommitSyncer).BeginPostCommitSync(ctx)
				defer finish()
			}
			beforeRounds, beforeSyncs := c.readRounds(id), node.base.syncs.Load()
			if err := postCommitSyncUpdate(ctx, scoped, "committed"); err != nil {
				t.Fatal(err)
			}
			if err := scoped.(meta.Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			wantRounds := 1
			if useProof {
				wantRounds = 0
			}
			if got := c.readRounds(id) - beforeRounds; got != wantRounds {
				t.Fatalf("fresh authenticated empty-Append read rounds=%d want=%d", got, wantRounds)
			}
			if got := node.base.syncs.Load() - beforeSyncs; got != 2 {
				t.Fatalf("native Sync calls=%d want Apply and subsequent explicit Sync", got)
			}
			// Proof consumption is one-shot even if the caller keeps the context.
			beforeRounds, beforeSyncs = c.readRounds(id), node.base.syncs.Load()
			if err := scoped.(meta.Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if got := c.readRounds(id) - beforeRounds; got != 1 {
				t.Fatalf("repeated Sync read rounds=%d want=1", got)
			}
			if got := node.base.syncs.Load() - beforeSyncs; got != 1 {
				t.Fatalf("repeated native Sync calls=%d want=1", got)
			}
		})
	}
}

func TestPostCommitSyncInvalidScopesUseFreshAuthenticatedReadRound(t *testing.T) {
	c, id := newPostCommitSyncCluster(t)
	node := c.nodes[id]
	scoped := newPostCommitSyncScopedEngine(t, node.engine)
	for _, scenario := range []string{"no-update", "finished", "finished-update", "finished-begin", "nested-scopes", "multiple-updates", "prepare-error", "canceled-update", "canceled-sync", "other-engine", "same-term-command", "native-sync-error"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, finish := scoped.(meta.PostCommitSyncer).BeginPostCommitSync(c.ctx)
			defer finish()
			if scenario != "no-update" && scenario != "other-engine" {
				if err := postCommitSyncUpdate(ctx, scoped, scenario); err != nil {
					t.Fatal(err)
				}
			}
			switch scenario {
			case "finished":
				finish()
			case "finished-update":
				finish()
				if err := postCommitSyncUpdate(ctx, scoped, "update using finished context"); err != nil {
					t.Fatal(err)
				}
			case "finished-begin":
				finish()
				var retainedFinish func()
				ctx, retainedFinish = scoped.(meta.PostCommitSyncer).BeginPostCommitSync(ctx)
				defer retainedFinish()
				if err := postCommitSyncUpdate(ctx, scoped, "begin using finished context"); err != nil {
					t.Fatal(err)
				}
			case "nested-scopes":
				parentCtx := ctx
				var childFinish func()
				ctx, childFinish = scoped.(meta.PostCommitSyncer).BeginPostCommitSync(parentCtx)
				defer childFinish()
				// Check the parent's invalidation before the child writes: an
				// intervening command must not be what forces this fallback.
				beforeRounds, beforeSyncs := c.readRounds(id), node.base.syncs.Load()
				if err := scoped.(meta.Syncer).Sync(parentCtx); err != nil {
					t.Fatal(err)
				}
				if got := c.readRounds(id) - beforeRounds; got != 1 {
					t.Fatalf("nested parent's read rounds=%d want=1", got)
				}
				if got := node.base.syncs.Load() - beforeSyncs; got != 1 {
					t.Fatalf("nested parent's native Sync calls=%d want=1", got)
				}
				if err := postCommitSyncUpdate(ctx, scoped, "nested child"); err != nil {
					t.Fatal(err)
				}
			case "multiple-updates":
				if err := postCommitSyncUpdate(ctx, scoped, "second"); err != nil {
					t.Fatal(err)
				}
			case "prepare-error":
				injected := errors.New("rejected metadata prepare")
				if err := scoped.Update(ctx, func(meta.Tx) error { return injected }); !errors.Is(err, injected) {
					t.Fatalf("prepare error=%v", err)
				}
			case "canceled-update", "canceled-sync":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				var err error
				if scenario == "canceled-update" {
					err = postCommitSyncUpdate(canceled, scoped, "canceled")
				} else {
					err = scoped.(meta.Syncer).Sync(canceled)
				}
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled operation error=%v want context.Canceled", err)
				}
			case "other-engine":
				for otherID, other := range c.nodes {
					if otherID != id {
						var otherFinish func()
						ctx, otherFinish = other.engine.BeginPostCommitSync(c.ctx)
						defer otherFinish()
						break
					}
				}
				if err := postCommitSyncUpdate(ctx, scoped, "foreign scope"); err != nil {
					t.Fatal(err)
				}
			case "same-term-command":
				term := node.authority.RaftStatus().Term
				if err := postCommitSyncUpdate(c.ctx, scoped, "intervening command"); err != nil {
					t.Fatal(err)
				}
				if got := node.authority.RaftStatus().Term; got != term {
					t.Fatalf("test changed term=%d want=%d", got, term)
				}
			case "native-sync-error":
				node.base.enqueue(weightedSyncStep{err: errWeightedDurabilitySync})
				beforeRounds := c.readRounds(id)
				if err := scoped.(meta.Syncer).Sync(ctx); !errors.Is(err, errWeightedDurabilitySync) {
					t.Fatalf("post-commit native Sync error=%v", err)
				}
				if got := c.readRounds(id) - beforeRounds; got != 0 {
					t.Fatalf("valid proof used %d read rounds before native Sync failed", got)
				}
			}
			beforeRounds, beforeSyncs := c.readRounds(id), node.base.syncs.Load()
			if err := scoped.(meta.Syncer).Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if got := c.readRounds(id) - beforeRounds; got != 1 {
				t.Fatalf("invalid scope read rounds=%d want=1", got)
			}
			if got := node.base.syncs.Load() - beforeSyncs; got != 1 {
				t.Fatalf("invalid scope native Sync calls=%d want=1", got)
			}
		})
	}
}

func TestPostCommitSyncDuringApplyUsesFreshRoundAndInvalidatesScope(t *testing.T) {
	c, id := newPostCommitSyncCluster(t)
	node := c.nodes[id]
	scoped := newPostCommitSyncScopedEngine(t, node.engine)
	ctx, finish := scoped.(meta.PostCommitSyncer).BeginPostCommitSync(c.ctx)
	defer finish()
	scope, ok := ctx.Value(postCommitSyncKey{}).(*postCommitSyncScope)
	if !ok {
		t.Fatal("replica did not create a post-commit scope")
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer closeWeightedRelease(&releaseOnce, release)
	node.base.enqueue(weightedSyncStep{entered: entered, release: release})
	beforeSyncs := node.base.syncs.Load()
	updateDone := make(chan error, 1)
	go func() { updateDone <- postCommitSyncUpdate(ctx, scoped, "blocked apply") }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Update did not enter its real Apply native Sync")
	}
	beforeRounds := c.readRounds(id)
	syncDone := make(chan error, 1)
	go func() { syncDone <- scoped.(meta.Syncer).Sync(ctx) }()
	// Use scope state only as an arrival latch. This makes the overlap with
	// the blocked real Apply deterministic; the assertions below observe the
	// actual authenticated read round and real native Sync after release.
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		scope.mu.Lock()
		arrived := scope.invalid && scope.updating
		scope.mu.Unlock()
		if arrived {
			break
		}
		select {
		case err := <-syncDone:
			t.Fatalf("Sync returned while Update held the Authority gate: %v", err)
		case <-deadline.C:
			t.Fatal("concurrent Sync did not invalidate the in-progress scope")
		case <-ticker.C:
		}
	}
	select {
	case err := <-updateDone:
		t.Fatalf("Update returned while real native Sync remained blocked: %v", err)
	default:
	}
	closeWeightedRelease(&releaseOnce, release)
	select {
	case err := <-updateDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Update did not finish after native Sync release")
	}
	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent Sync did not finish after Update")
	}
	if got := c.readRounds(id) - beforeRounds; got != 1 {
		t.Fatalf("concurrent Sync read rounds=%d want=1", got)
	}
	if got := node.base.syncs.Load() - beforeSyncs; got != 2 {
		t.Fatalf("native Sync calls=%d want Apply and concurrent explicit Sync", got)
	}
	// The Update's eventual successful completion must not restore a proof to
	// a scope that an overlapping Sync already invalidated.
	beforeRounds, beforeSyncs = c.readRounds(id), node.base.syncs.Load()
	if err := scoped.(meta.Syncer).Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := c.readRounds(id) - beforeRounds; got != 1 {
		t.Fatalf("completed invalid scope read rounds=%d want=1", got)
	}
	if got := node.base.syncs.Load() - beforeSyncs; got != 1 {
		t.Fatalf("completed invalid scope native Sync calls=%d want=1", got)
	}
}

func TestPostCommitSyncFinishRevokesTakenProofWaitingForAuthorityGate(t *testing.T) {
	c, id := newPostCommitSyncCluster(t)
	node := c.nodes[id]
	scoped := newPostCommitSyncScopedEngine(t, node.engine)
	ctx, finish := scoped.(meta.PostCommitSyncer).BeginPostCommitSync(c.ctx)
	defer finish()
	if err := postCommitSyncUpdate(ctx, scoped, "proof awaiting gate"); err != nil {
		t.Fatal(err)
	}
	scope, ok := ctx.Value(postCommitSyncKey{}).(*postCommitSyncScope)
	if !ok {
		t.Fatal("replica did not create a post-commit scope")
	}
	scope.mu.Lock()
	minted := scope.proof != nil
	scope.mu.Unlock()
	if !minted {
		t.Fatal("successful Update did not mint the proof required by this race")
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer closeWeightedRelease(&releaseOnce, release)
	barrierDone := make(chan error, 1)
	go func() {
		barrierDone <- node.authority.ViewBarrier(c.ctx, func(clustermeta.Status) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-c.ctx.Done():
				return c.ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking ViewBarrier did not acquire the Authority gate")
	}
	// The blocking read's own quorum is outside the measurement. It leaves
	// the application/Raft cut unchanged, so only revocation can force the
	// following taken proof back through a fresh quorum.
	beforeRounds, beforeSyncs := c.readRounds(id), node.base.syncs.Load()
	syncDone := make(chan error, 1)
	go func() { syncDone <- scoped.(meta.Syncer).Sync(ctx) }()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		scope.mu.Lock()
		taken := scope.consumed
		scope.mu.Unlock()
		if taken {
			break
		}
		select {
		case err := <-syncDone:
			t.Fatalf("Sync returned before taking its proof while the gate was held: %v", err)
		case <-deadline.C:
			t.Fatal("Sync did not take its post-commit proof")
		case <-ticker.C:
		}
	}
	finish()
	select {
	case err := <-syncDone:
		t.Fatalf("Sync returned while another ViewBarrier held the Authority gate: %v", err)
	default:
	}
	closeWeightedRelease(&releaseOnce, release)
	select {
	case err := <-barrierDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocking ViewBarrier did not finish after release")
	}
	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Sync did not finish after its taken proof was revoked")
	}
	if got := c.readRounds(id) - beforeRounds; got != 1 {
		t.Fatalf("revoked taken-proof read rounds=%d want=1", got)
	}
	if got := node.base.syncs.Load() - beforeSyncs; got != 1 {
		t.Fatalf("revoked taken-proof native Sync calls=%d want=1", got)
	}
}

func TestPostCommitSyncExternalPublicationFailureKeepsDirtyRetry(t *testing.T) {
	c, id := newPostCommitSyncCluster(t)
	node := c.nodes[id]
	scoped := newPostCommitSyncScopedEngine(t, node.engine)
	namespace, err := meta.OpenNamespace(c.ctx, scoped)
	if err != nil {
		t.Fatal(err)
	}
	chunks := &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}, MaxAttempts: 1}
	storage, err := core.New(core.Config{
		Namespace: namespace, Chunks: chunks, ChunkSize: 1024,
		Workers: 1, WriteQueue: 2, Read: &core.ReadConfig{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
	})
	file, err := storage.CreateFile(c.ctx, 1, "external-post-commit", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	current, err := namespace.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("p"), 1024)
	ref, err := chunks.Put(c.ctx, payload)
	if err != nil {
		t.Fatal(err)
	}
	node.base.syncs.Store(0)
	node.base.enqueue(weightedSyncStep{}, weightedSyncStep{}, weightedSyncStep{err: errWeightedDurabilitySync})
	beforeRounds := c.readRounds(id)
	admissionCalls := 0
	_, err = file.CommitExternalBeforeAdmitted(c.ctx, core.ExternalVersion(current), int64(len(payload)),
		[]core.ExternalChunk{{Index: 0, Ref: ref}}, time.Now().Add(time.Minute), func(context.Context) error {
			admissionCalls++
			return nil
		})
	if !errors.Is(err, errWeightedDurabilitySync) {
		t.Fatalf("external commit error=%v want post-publication native Sync failure", err)
	}
	if admissionCalls != 1 {
		t.Fatalf("external admission calls=%d want=1", admissionCalls)
	}
	if got := node.base.syncs.Load(); got != 3 {
		t.Fatalf("native Sync calls=%d want pre-drain, Apply and post-publication", got)
	}
	if got := c.readRounds(id) - beforeRounds; got != 1 {
		t.Fatalf("external commit read rounds=%d want only pre-drain", got)
	}
	committed, err := namespace.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	if committed.Size != int64(len(payload)) || len(committed.Chunks) != 1 || committed.Chunks[0] != ref {
		t.Fatalf("published mapping after later Sync failure=%+v", committed)
	}
	// The failed post-publication Sync must not inherit the pre-drain durable
	// generation. A new ordinary File.Sync must run a fresh quorum and fsync.
	beforeRounds, beforeSyncs := c.readRounds(id), node.base.syncs.Load()
	if err := file.Sync(c.ctx, true); err != nil {
		t.Fatalf("retry external metadata durability: %v", err)
	}
	if got := node.base.syncs.Load() - beforeSyncs; got != 1 {
		t.Fatalf("retry native Sync calls=%d want=1", got)
	}
	if got := c.readRounds(id) - beforeRounds; got != 1 {
		t.Fatalf("retry read rounds=%d want=1", got)
	}
	readback := make([]byte, len(payload))
	if n, err := file.ReadAt(c.ctx, readback, 0); err != nil || n != len(payload) || !bytes.Equal(readback, payload) {
		t.Fatalf("published payload after retry: bytes=%d equal=%t error=%v", n, bytes.Equal(readback, payload), err)
	}
	beforeSyncs = node.base.syncs.Load()
	if err := file.Close(c.ctx); err != nil {
		t.Fatal(err)
	}
	if got := node.base.syncs.Load(); got != beforeSyncs {
		t.Fatalf("Close repeated successful retry: before=%d after=%d", beforeSyncs, got)
	}
}

func TestPostCommitSyncExternalHistoryKeepsFreshMetadataReadRounds(t *testing.T) {
	c, id := newPostCommitSyncCluster(t)
	node := c.nodes[id]
	scoped := newPostCommitSyncScopedEngine(t, node.engine)
	namespace, err := meta.OpenNamespace(c.ctx, scoped)
	if err != nil {
		t.Fatal(err)
	}
	chunks := &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}, MaxAttempts: 1}
	storage, err := core.New(core.Config{
		Namespace: namespace, Chunks: chunks, ChunkSize: 1024,
		Workers: 1, WriteQueue: 2, Read: &core.ReadConfig{},
		History: &core.HistoryConfig{Mode: "backend"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
	})
	file, err := storage.CreateFile(c.ctx, 1, "external-history", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	before, err := namespace.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("h"), 1024)
	ref, err := chunks.Put(c.ctx, payload)
	if err != nil {
		t.Fatal(err)
	}
	beforeRounds, beforeSyncs := c.readRounds(id), node.base.syncs.Load()
	committed, err := file.CommitExternal(c.ctx, core.ExternalVersion(before), int64(len(payload)),
		[]core.ExternalChunk{{Index: 0, Ref: ref}})
	if err != nil {
		t.Fatal(err)
	}
	// History keeps its original path without a post-commit proof scope. The
	// pre-drain, RecordHistory, history and post-publication explicit Syncs
	// must each retain a fresh quorum and their real native Sync.
	if got := c.readRounds(id) - beforeRounds; got != 4 {
		t.Fatalf("history read rounds=%d want pre-drain, RecordHistory, history and post-publication", got)
	}
	if got := node.base.syncs.Load() - beforeSyncs; got != 6 {
		t.Fatalf("history native Sync calls=%d want two Applies and four explicit Syncs", got)
	}
	if committed.Size != int64(len(payload)) || len(committed.Chunks) != 1 || committed.Chunks[0] != ref {
		t.Fatalf("published history mapping=%+v", committed)
	}
	versions, err := storage.HistoryVersions(c.ctx, meta.HistoryQuery{Inode: file.Inode()})
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 {
		t.Fatalf("external preimage versions=%d want=1", len(versions))
	}
	if versions[0].Operation != "write" || versions[0].Path != "/external-history" || core.ExternalVersion(versions[0].Entry) != core.ExternalVersion(before) {
		t.Fatalf("external history did not preserve the complete preimage: %+v", versions[0])
	}
	readback := make([]byte, len(payload))
	if n, err := file.ReadAt(c.ctx, readback, 0); err != nil || n != len(payload) || !bytes.Equal(readback, payload) {
		t.Fatalf("history payload: bytes=%d equal=%t error=%v", n, bytes.Equal(readback, payload), err)
	}
	beforeSyncs = node.base.syncs.Load()
	if err := file.Close(c.ctx); err != nil {
		t.Fatal(err)
	}
	if got := node.base.syncs.Load(); got != beforeSyncs {
		t.Fatalf("Close repeated successful history publication Sync: before=%d after=%d", beforeSyncs, got)
	}
}
