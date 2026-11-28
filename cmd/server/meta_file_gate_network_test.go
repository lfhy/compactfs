package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

// Independent synchronous databases and authenticated TCP/WebSocket voters in
// one process. Rejected RPCs below are not a host firewall or physical fault.
type metaGateNetwork struct {
	ctx      context.Context
	nodes    map[string]*cm.Authority
	servers  map[string]*httptest.Server
	rpc      map[string]*cluster.RPCServer
	links    map[string]*metaGateNetworkLink
	isolated atomic.Bool
	phase    atomic.Int64
	mu       sync.Mutex
	nonces   map[int64]map[string]struct{}
	denied   uint64
}

type metaGateNetworkLink struct {
	mu     sync.Mutex
	client *cluster.RPCClient
}

const metaGateNetworkSecret = "meta-file-gate-0123456789abcdef0123456789abcdef-"

func newMetaGateNetwork(t *testing.T) *metaGateNetwork {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	f := &metaGateNetwork{ctx: ctx, nodes: map[string]*cm.Authority{}, servers: map[string]*httptest.Server{},
		rpc: map[string]*cluster.RPCServer{}, links: map[string]*metaGateNetworkLink{}, nonces: map[int64]map[string]struct{}{}}
	t.Cleanup(func() {
		cancel()
		for _, a := range f.nodes {
			if err := a.Close(); err != nil {
				t.Error(err)
			}
		}
		for _, link := range f.links {
			link.mu.Lock()
			if link.client != nil {
				_ = link.client.Close()
			}
			link.mu.Unlock()
		}
		for id, rpc := range f.rpc {
			stop, done := context.WithTimeout(context.Background(), time.Second)
			if err := rpc.Close(stop); err != nil {
				t.Error(err)
			}
			done()
			f.servers[id].Close()
		}
	})
	members := []raft.Member{{ID: "a", Weight: 1, Priority: 10}, {ID: "b", Weight: 1}, {ID: "c", Weight: 1}}
	keys := map[string]cluster.Identity{}
	root := t.TempDir()
	for _, member := range members {
		id := member.ID
		keys[id+"-ak"] = cluster.Identity{Principal: id, SecretAccessKey: metaGateNetworkSecret + id, Roles: []string{"meta"}}
		a, err := cm.Open(cm.Config{Directory: filepath.Join(root, id), ClusterID: "meta-file-gate-authority", NodeID: id,
			PeerNodeID: "raft:meta-file-gate", Incarnation: "meta-file-gate-generation", Epoch: 1, Role: cm.Follower,
			Weighted: true, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ReplicationTimeout: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		f.nodes[id] = a
		for _, other := range members {
			if other.ID != id {
				f.links[id+":"+other.ID] = &metaGateNetworkLink{}
			}
		}
	}
	for _, member := range members {
		id := member.ID
		rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "meta-file-gate-authority", NodeID: "meta", Keys: keys,
			Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
				var q raft.Request
				if method == "authority.raft" && json.Unmarshal(raw, &q) == nil && f.isolated.Load() && (id == "a" || q.NodeID == "a") {
					f.mu.Lock()
					f.denied++
					f.mu.Unlock()
					return nil, cluster.Error(cluster.CodeUnavailable, "test rejects isolated leader RPC")
				}
				return f.nodes[id].HandleRPC(ctx, p, method, raw)
			}})
		if err != nil {
			t.Fatal(err)
		}
		f.rpc[id], f.servers[id] = rpc, httptest.NewServer(rpc)
	}
	for _, member := range members {
		id := member.ID
		cfg := raft.Config{Directory: filepath.Join(root, id, "raft"), ClusterID: "meta-file-gate", NodeID: id, Members: members,
			ElectionTimeout: 500 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
			Call: func(ctx context.Context, target string, q raft.Request) (raft.Response, error) {
				return f.call(ctx, id, target, q)
			}}
		if err := raft.Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		if err := f.nodes[id].StartWeightedRaft(ctx, cfg, func(context.Context, cm.Status) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	metaGateNetworkWait(t, ctx, func() bool { return f.nodes["a"].Status().Active }, "three TCP voters did not activate a")
	return f
}

func (f *metaGateNetwork) call(ctx context.Context, from, target string, q raft.Request) (raft.Response, error) {
	if phase := f.phase.Load(); from == "a" && phase != 0 && q.ReadID != "" {
		f.mu.Lock()
		if f.nonces[phase] == nil {
			f.nonces[phase] = map[string]struct{}{}
		}
		f.nonces[phase][q.ReadID] = struct{}{}
		f.mu.Unlock()
	}
	link := f.links[from+":"+target]
	link.mu.Lock()
	defer link.mu.Unlock()
	if link.client == nil {
		client, err := cluster.DialRPC(ctx, f.servers[target].URL, cluster.RPCClientConfig{ClusterID: "meta-file-gate-authority", NodeID: "meta",
			AccessKeyID: from + "-ak", SecretAccessKey: metaGateNetworkSecret + from})
		if err != nil {
			return raft.Response{}, err
		}
		link.client = client
	}
	var response raft.Response
	err := link.client.Call(ctx, "authority.raft", q, &response)
	if err != nil {
		select {
		case <-link.client.Done():
			link.client = nil
		default:
		}
	}
	return response, err
}

func metaGateNetworkWait(t *testing.T, ctx context.Context, ready func() bool, message string) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatal(message, ctx.Err())
		case <-tick.C:
		}
	}
}

func TestMetaFileGateNetworkSealedMembersAndLateCallerNeedFreshQuorum(t *testing.T) {
	for _, loseMajority := range []bool{false, true} {
		t.Run(fmt.Sprint(loseMajority), func(t *testing.T) {
			f := newMetaGateNetwork(t)
			generation := metaServiceGeneration{authority: f.nodes["a"], expected: f.nodes["a"].Status()}
			proved, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			gate := newMetaFileGate(f.ctx, func(ctx context.Context) error {
				phase := f.phase.Add(1)
				err := generation.Gate(ctx)
				if phase == 1 && err == nil {
					close(proved)
					// Deliberately delay after the real network proof completed.
					// Calls arriving now are too late to share that proof.
					<-release
				}
				return err
			})
			t.Cleanup(func() {
				unblock()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if err := gate.Close(ctx); err != nil {
					t.Error(err)
				}
			})
			first := make(chan error, 1)
			go func() { first <- gate.Do(f.ctx) }()
			select {
			case <-proved:
			case <-f.ctx.Done():
				t.Fatal("first caller obtained no actual quorum", f.ctx.Err())
			}
			late := []chan error{make(chan error, 1), make(chan error, 1)}
			for _, result := range late {
				go func() { result <- gate.Do(f.ctx) }()
			}
			metaGateNetworkWait(t, f.ctx, func() bool { return gate.Stats().Queued == 2 }, "late callers did not queue")
			f.isolated.Store(loseMajority)
			unblock()
			if err := <-first; err != nil {
				t.Fatalf("completed proof was lost: %v", err)
			}
			for _, result := range late {
				err := <-result
				if (err != nil) != loseMajority {
					t.Fatalf("late caller majority loss=%t err=%v", loseMajority, err)
				}
			}
			stats := gate.Stats()
			if stats.Calls != 2 || stats.Requests != 3 || stats.MaxGroup != 2 {
				t.Fatalf("sealed members did not share exactly one new gate: %+v", stats)
			}
			f.mu.Lock()
			firstIDs, secondIDs := f.nonces[1], f.nonces[2]
			if len(firstIDs) == 0 || len(secondIDs) == 0 || loseMajority && f.denied == 0 {
				t.Errorf("missing actual nonce/RPC evidence: first=%v second=%v denied=%d", firstIDs, secondIDs, f.denied)
			}
			for id := range secondIDs {
				if _, old := firstIDs[id]; old {
					t.Errorf("later members reused a previous quorum nonce %q", id)
				}
			}
			t.Logf("network quorum nonces: first=%d next=%d isolated-rejections=%d", len(firstIDs), len(secondIDs), f.denied)
			f.mu.Unlock()
		})
	}
}
