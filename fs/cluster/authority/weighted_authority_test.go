package authority_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils/raft"
)

const relocatableReleaseCapabilityName = "compactfs.writerlease.relocatable-release"
const relocatableReleaseBatchCapabilityName = "compactfs.writerlease.relocatable-release-batch"
const servingDrainV2CapabilityName = "compactfs.authority.serving-drain-v2"

type weightedFaultEngine struct {
	meta.Engine
	fail    atomic.Bool
	blockMu sync.Mutex
	block   <-chan struct{}
	entered chan<- struct{}
}

func (e *weightedFaultEngine) Update(ctx context.Context, fn func(meta.Tx) error) error {
	if e.fail.Load() {
		return errors.New("injected native metadata failure")
	}
	e.blockMu.Lock()
	block, entered := e.block, e.entered
	e.blockMu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return e.Engine.Update(ctx, fn)
}
func (e *weightedFaultEngine) Sync(ctx context.Context) error {
	if syncer, ok := e.Engine.(meta.Syncer); ok {
		return syncer.Sync(ctx)
	}
	return nil
}

type weightedAuthorityNode struct {
	authority                    *cm.Authority
	base                         *weightedFaultEngine
	engine                       *replica.Engine
	placement                    *clusterstore.Store
	data                         *clusterdata.Client
	allow                        atomic.Bool
	activations                  atomic.Uint64
	hideCrossEngineCapability    atomic.Bool
	hideRelocatableCapability    atomic.Bool
	hideReleaseBatchCapability   atomic.Bool
	hideServingDrainV2Capability atomic.Bool
}
type weightedAuthorityPeer struct {
	mu     sync.Mutex
	client *cluster.RPCClient
}
type weightedAuthorityCluster struct {
	t            *testing.T
	root         string
	ctx          context.Context
	cancel       context.CancelFunc
	mu           sync.Mutex
	nodes        map[string]*weightedAuthorityNode
	servers      map[string]*httptest.Server
	rpc          map[string]*cluster.RPCServer
	peers        map[string]*weightedAuthorityPeer
	blocked      map[string]bool
	members      []raft.Member
	activated    chan string
	initialAllow bool
}

func newWeightedAuthorityCluster(t *testing.T, allow bool) *weightedAuthorityCluster {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &weightedAuthorityCluster{t: t, root: t.TempDir(), ctx: ctx, cancel: cancel, nodes: map[string]*weightedAuthorityNode{}, servers: map[string]*httptest.Server{}, rpc: map[string]*cluster.RPCServer{}, peers: map[string]*weightedAuthorityPeer{}, blocked: map[string]bool{}, members: []raft.Member{{ID: "a", Weight: 1, Priority: 10}, {ID: "b", Weight: 1, Priority: 1}, {ID: "c", Weight: 1, Priority: 1}}, activated: make(chan string, 64), initialAllow: allow}
	keys := map[string]cluster.Identity{
		"outsider-ak": {Principal: "outsider", SecretAccessKey: secret + "-outsider", Roles: []string{"meta"}},
		"client-ak":   {Principal: "a", SecretAccessKey: secret + "-client", Roles: []string{"client"}},
	}
	for _, m := range f.members {
		keys[m.ID+"-ak"] = cluster.Identity{Principal: m.ID, SecretAccessKey: secret + "-" + m.ID, Roles: []string{"meta"}}
	}
	for _, m := range f.members {
		id := m.ID
		server, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "weighted-authority", NodeID: "meta", Keys: keys, MaxMessageBytes: 16 << 20, Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			f.mu.Lock()
			n := f.nodes[id]
			f.mu.Unlock()
			if n == nil {
				return nil, cluster.Error(cluster.CodeUnavailable, "replica stopped")
			}
			result, err := n.authority.HandleRPC(ctx, p, method, raw)
			if response, ok := result.(raft.Response); err == nil && ok && n.hideCrossEngineCapability.Load() {
				var capabilities []raft.Capability
				for _, capability := range response.Capabilities {
					if capability.Name != "compactfs.authority.migration-fence-cross-engine" {
						capabilities = append(capabilities, capability)
					}
				}
				response.Capabilities = capabilities
				result = response
			}
			if response, ok := result.(raft.Response); err == nil && ok && n.hideRelocatableCapability.Load() {
				var capabilities []raft.Capability
				for _, capability := range response.Capabilities {
					if capability.Name != relocatableReleaseCapabilityName {
						capabilities = append(capabilities, capability)
					}
				}
				response.Capabilities = capabilities
				result = response
			}
			if response, ok := result.(raft.Response); err == nil && ok && n.hideReleaseBatchCapability.Load() {
				var capabilities []raft.Capability
				for _, capability := range response.Capabilities {
					if capability.Name != relocatableReleaseBatchCapabilityName {
						capabilities = append(capabilities, capability)
					}
				}
				response.Capabilities = capabilities
				result = response
			}
			if response, ok := result.(raft.Response); err == nil && ok && n.hideServingDrainV2Capability.Load() {
				var capabilities []raft.Capability
				for _, capability := range response.Capabilities {
					if capability.Name != servingDrainV2CapabilityName {
						capabilities = append(capabilities, capability)
					}
				}
				response.Capabilities = capabilities
				result = response
			}
			return result, err
		}})
		if err != nil {
			t.Fatal(err)
		}
		f.rpc[id] = server
		f.servers[id] = httptest.NewServer(server)
		for _, other := range f.members {
			if other.ID != id {
				f.peers[id+":"+other.ID] = &weightedAuthorityPeer{}
			}
		}
	}
	t.Cleanup(func() {
		cancel()
		for _, m := range f.members {
			f.stop(m.ID)
		}
		for _, p := range f.peers {
			p.mu.Lock()
			if p.client != nil {
				_ = p.client.Close()
				p.client = nil
			}
			p.mu.Unlock()
		}
		for id, server := range f.rpc {
			ctx, stop := context.WithTimeout(context.Background(), time.Second)
			_ = server.Close(ctx)
			stop()
			f.servers[id].Close()
		}
	})
	for _, m := range f.members {
		f.start(m.ID, true)
	}
	return f
}
func (f *weightedAuthorityCluster) start(id string, initial bool) {
	f.t.Helper()
	dir := filepath.Join(f.root, id)
	a, err := cm.Open(cm.Config{Directory: filepath.Join(dir, "authority"), ClusterID: "weighted-authority", NodeID: id, PeerNodeID: "raft:fixed-group", Incarnation: "weighted-generation", Epoch: 4, Role: cm.Follower, Weighted: true, ReplicationTimeout: 400 * time.Millisecond})
	if err != nil {
		f.t.Fatal(err)
	}
	base, err := meta.OpenBolt(filepath.Join(dir, "namespace.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		_ = a.Close()
		f.t.Fatal(err)
	}
	fault := &weightedFaultEngine{Engine: base}
	engine, err := replica.NewEngine(fault, a, "namespace")
	if err != nil {
		_ = base.Close()
		_ = a.Close()
		f.t.Fatal(err)
	}
	data, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		f.t.Fatal(err)
	}
	placement, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(dir, "placement.db"), Client: data, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		f.t.Fatal(err)
	}
	if err = a.Register("placement", placement.Apply); err != nil {
		f.t.Fatal(err)
	}
	if err = a.RegisterWatermark("placement", placement.AppliedSequence); err != nil {
		f.t.Fatal(err)
	}
	placement.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := a.Transact(ctx, "placement", prepare)
		return err
	})
	n := &weightedAuthorityNode{authority: a, base: fault, engine: engine, placement: placement, data: data}
	n.allow.Store(f.initialAllow)
	cfg := raft.Config{Directory: filepath.Join(dir, "authority", "raft"), ClusterID: "fixed-group", NodeID: id, Members: f.members, ElectionTimeout: 180 * time.Millisecond, HeartbeatInterval: 25 * time.Millisecond, RPCTimeout: 100 * time.Millisecond, MaxBatchEntries: 3}
	if initial {
		if err = raft.Initialize(cfg); err != nil {
			f.t.Fatal(err)
		}
	}
	cfg.Call = func(ctx context.Context, target string, req raft.Request) (raft.Response, error) {
		f.mu.Lock()
		blocked := f.blocked[id+":"+target]
		peer := f.peers[id+":"+target]
		endpoint := f.servers[target].URL
		f.mu.Unlock()
		if blocked {
			return raft.Response{}, errors.New("partition")
		}
		peer.mu.Lock()
		defer peer.mu.Unlock()
		if peer.client == nil {
			client, err := cluster.DialRPC(ctx, endpoint, cluster.RPCClientConfig{ClusterID: "weighted-authority", NodeID: "meta", AccessKeyID: id + "-ak", SecretAccessKey: secret + "-" + id, MaxMessageBytes: 16 << 20})
			if err != nil {
				return raft.Response{}, err
			}
			peer.client = client
		}
		var resp raft.Response
		err := peer.client.Call(ctx, "authority.raft", req, &resp)
		if err != nil {
			_ = peer.client.Close()
			peer.client = nil
		}
		return resp, err
	}
	f.mu.Lock()
	f.nodes[id] = n
	f.mu.Unlock()
	if err = a.StartWeightedRaft(f.ctx, cfg, func(context.Context, cm.Status) error {
		n.activations.Add(1)
		select {
		case f.activated <- id:
		default:
		}
		if !n.allow.Load() {
			return errors.New("Data gate acknowledgement refused")
		}
		return nil
	}); err != nil {
		f.t.Fatal(err)
	}
}
func (f *weightedAuthorityCluster) stop(id string) {
	f.mu.Lock()
	n := f.nodes[id]
	f.nodes[id] = nil
	f.mu.Unlock()
	if n == nil {
		return
	}
	if err := n.authority.Close(); err != nil {
		f.t.Error(err)
	}
	if err := n.engine.Close(); err != nil {
		f.t.Error(err)
	}
	if err := n.placement.Close(); err != nil {
		f.t.Error(err)
	}
	n.data.Close()
}
func (f *weightedAuthorityCluster) partition(groups ...[]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blocked = map[string]bool{}
	for i, a := range groups {
		for j, b := range groups {
			if i == j {
				continue
			}
			for _, x := range a {
				for _, y := range b {
					f.blocked[x+":"+y] = true
				}
			}
		}
	}
}
func (f *weightedAuthorityCluster) heal() { f.mu.Lock(); f.blocked = map[string]bool{}; f.mu.Unlock() }
func awaitWeightedAuthority(t *testing.T, condition func() bool) {
	t.Helper()
	timer := time.NewTimer(8 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-timer.C:
			t.Fatal("weighted authority condition timed out")
		case <-ticker.C:
		}
	}
}
func (f *weightedAuthorityCluster) leader(ids ...string) *weightedAuthorityNode {
	f.t.Helper()
	var leader *weightedAuthorityNode
	awaitWeightedAuthority(f.t, func() bool {
		for _, id := range ids {
			f.mu.Lock()
			n := f.nodes[id]
			f.mu.Unlock()
			if n != nil && n.authority.Status().Active {
				ctx, cancel := context.WithTimeout(context.Background(), 180*time.Millisecond)
				err := n.authority.Check(ctx)
				cancel()
				if err == nil {
					leader = n
					return true
				}
			}
		}
		return false
	})
	return leader
}
func weightedAuthorityPut(t *testing.T, n *weightedAuthorityNode, key, value string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := n.engine.Update(ctx, func(tx meta.Tx) error { return tx.Put([]byte("values"), []byte(key), []byte(value)) }); err != nil {
		t.Fatal(err)
	}
}
func (f *weightedAuthorityCluster) putPlacement(t *testing.T, n *weightedAuthorityNode, key string) {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{"version": 1, "key": key, "delete": true, "identity": "weighted-shared-backend"})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := n.authority.Commit(ctx, "placement", payload); err != nil {
		t.Fatal(err)
	}
}

func TestWeightedAuthorityAuthenticatedDomainsAndNativeRebuild(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	weightedAuthorityPut(t, leader, "first", "one")
	f.putPlacement(t, leader, "placement/object")
	weightedAuthorityPut(t, leader, "second", "two")
	expected := leader.authority.Status()
	if expected.Applied != 3 || expected.DomainApplied["namespace"] != 3 || expected.DomainApplied["placement"] != 2 {
		t.Fatalf("business seq consumed Raft noop: %+v", expected)
	}
	follower := ""
	for _, m := range f.members {
		if f.nodes[m.ID] != leader {
			follower = m.ID
			break
		}
	}
	awaitWeightedAuthority(t, func() bool {
		s := f.nodes[follower].authority.Status()
		return s.HeadHash == expected.HeadHash && s.Applied == 3
	})
	n := f.nodes[follower]
	called := false
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	err := n.engine.View(ctx, func(meta.ReadTx) error { called = true; return nil })
	cancel()
	if !errors.Is(err, cm.ErrNotLeader) || called || n.authority.Status().Active || n.authority.Status().Role != cm.Follower {
		t.Fatalf("follower admitted native view: %v %+v", err, n.authority.Status())
	}
	// Lose BOTH native DBs while preserving authority and Raft WALs. Replaying
	// only 'new' entries would leave the namespace and placement markers empty.
	f.stop(follower)
	dir := filepath.Join(f.root, follower)
	for _, name := range []string{"namespace.db", "placement.db"} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	f.start(follower, false)
	n = f.nodes[follower]
	awaitWeightedAuthority(t, func() bool { s := n.authority.Status(); return s.HeadHash == expected.HeadHash && s.Applied == 3 })
	if got := value(t, n.base, "first"); got != "one" {
		t.Fatalf("rebuilt first=%q", got)
	}
	if got := value(t, n.base, "second"); got != "two" {
		t.Fatalf("rebuilt second=%q", got)
	}
	namespaceMarker, err := meta.ReadReplicatedSequence(context.Background(), n.base, "namespace")
	if err != nil || namespaceMarker != 3 {
		t.Fatalf("native namespace marker %d %v", namespaceMarker, err)
	}
	placementMarker, err := n.placement.AppliedSequence(context.Background())
	if err != nil || placementMarker != 2 {
		t.Fatalf("native placement marker %d %v", placementMarker, err)
	}
	if n.placement.StorageIdentity() != "weighted-shared-backend" {
		t.Fatal("placement identity not replayed")
	}
	// Then lose the whole replica directory. Intact peers, not the erased
	// identity's weight, authorize full WAL reconstruction and voting recovery.
	f.stop(follower)
	if err = os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	f.start(follower, false)
	n = f.nodes[follower]
	awaitWeightedAuthority(t, func() bool {
		s := n.authority.Status()
		return n.authority.RaftStatus().VotingReady && s.Applied == 3 && s.HeadHash == expected.HeadHash
	})
	if got := value(t, n.base, "second"); got != "two" {
		t.Fatal("fresh full replica lost native content")
	}
	// Lose ONLY the authority journal and voting WAL while preserving both
	// ahead native databases. The new nonvoter must remain reachable to catch
	// up; its initial marker mismatch must not terminate the replica.
	f.stop(follower)
	if err = os.RemoveAll(filepath.Join(dir, "authority")); err != nil {
		t.Fatal(err)
	}
	f.start(follower, false)
	n = f.nodes[follower]
	awaitWeightedAuthority(t, func() bool {
		s := n.authority.Status()
		return n.authority.RaftStatus().VotingReady && s.Applied == 3 && s.HeadHash == expected.HeadHash
	})
	if got := value(t, n.base, "first"); got != "one" {
		t.Fatal("authority-only recovery replaced intact native data")
	}
	if err := n.authority.Register("late-domain", func(context.Context, uint64, []byte) error { return nil }); err == nil {
		t.Fatal("started consensus accepted a new unvalidated domain")
	}
	if err := n.authority.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return 0, nil }); err == nil {
		t.Fatal("started consensus accepted a replacement native watermark")
	}
	// With the old leader stopped, the two surviving identities need BOTH
	// weights. A successful election and write prove the rebuilt member can
	// vote again and that activation validates the reconstructed native cut.
	oldID := leader.authority.Status().NodeID
	f.stop(oldID)
	var remaining []string
	for _, m := range f.members {
		if m.ID != oldID {
			remaining = append(remaining, m.ID)
		}
	}
	elected := f.leader(remaining...)
	weightedAuthorityPut(t, elected, "after-authority-loss", "confirmed")
	awaitWeightedAuthority(t, func() bool { return n.authority.Status().Applied == 4 })
	if got := value(t, n.base, "after-authority-loss"); got != "confirmed" {
		t.Fatal("rebuilt authority could not persist a later quorum write")
	}
}
func TestWeightedAuthorityPartitionedLeaderAndFollowerAdmission(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	old := f.leader("a", "b", "c")
	weightedAuthorityPut(t, old, "committed", "before")
	oldID := old.authority.Status().NodeID
	var others []string
	for _, m := range f.members {
		if m.ID != oldID {
			others = append(others, m.ID)
		}
	}
	f.partition([]string{oldID}, others)
	called := false
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	err := old.authority.ViewBarrier(ctx, func(cm.Status) error { called = true; return nil })
	cancel()
	if err == nil || called {
		t.Fatalf("isolated leader passed read barrier: %v", err)
	}
	next := f.leader(others...)
	weightedAuthorityPut(t, next, "majority", "after")
	expected := next.authority.Status()
	ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
	err = old.engine.Update(ctx, func(tx meta.Tx) error { return tx.Put([]byte("values"), []byte("stale"), []byte("forbidden")) })
	cancel()
	if err == nil {
		t.Fatal("isolated old leader acknowledged write")
	}
	f.heal()
	awaitWeightedAuthority(t, func() bool {
		s := old.authority.Status()
		return s.Role == cm.Follower && !s.Active && s.Applied == expected.Applied && s.HeadHash == expected.HeadHash
	})
	if got := value(t, old.base, "majority"); got != "after" {
		t.Fatal("old leader did not reconstruct majority prefix")
	}
}
func TestWeightedAuthorityActivationFailureAndNativeApplyFailClosed(t *testing.T) {
	f := newWeightedAuthorityCluster(t, false)
	var id string
	select {
	case id = <-f.activated:
	case <-time.After(5 * time.Second):
		t.Fatal("leader never attempted activation")
	}
	n := f.nodes[id]
	if n.authority.Status().Active {
		t.Fatal("failed Data acknowledgement activated leader")
	}
	called := false
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	err := n.authority.ViewBarrier(ctx, func(cm.Status) error { called = true; return nil })
	cancel()
	if err == nil || called {
		t.Fatal("activation failure admitted view")
	}
	n.allow.Store(true)
	leader := f.leader(id)
	weightedAuthorityPut(t, leader, "safe", "before-failure")
	leader.base.fail.Store(true)
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	err = leader.engine.Update(ctx, func(tx meta.Tx) error { return tx.Put([]byte("values"), []byte("failed"), []byte("must-not-ack")) })
	cancel()
	if err == nil {
		t.Fatal("native Apply failure acknowledged")
	}
	awaitWeightedAuthority(t, func() bool { return !leader.authority.Status().Active && leader.authority.RaftStatus().Error != "" })
	ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
	err = leader.authority.Check(ctx)
	cancel()
	if err == nil {
		t.Fatal("failed native FSM retained admission")
	}
	if got := value(t, leader.base, "failed"); got != "" {
		t.Fatal("failed native update became visible")
	}
	// The committed command survives its caller's indeterminate error. A
	// restart must reopen the application journal even if the failure landed
	// after its commit decision and before the native marker was saved.
	failedID := leader.authority.Status().NodeID
	f.stop(failedID)
	f.start(failedID, false)
	recovered := f.nodes[failedID]
	awaitWeightedAuthority(t, func() bool { return recovered.authority.Status().Applied >= 2 })
	if got := value(t, recovered.base, "failed"); got != "must-not-ack" {
		t.Fatalf("committed failed Apply was rolled back: %q", got)
	}
}

func TestWeightedAuthorityRPCRequiresConfiguredPhysicalReplica(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	id := leader.authority.Status().NodeID
	for _, identity := range []struct{ ak, sk string }{{"outsider-ak", secret + "-outsider"}, {"client-ak", secret + "-client"}} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		client, err := cluster.DialRPC(ctx, f.servers[id].URL, cluster.RPCClientConfig{ClusterID: "weighted-authority", NodeID: "meta", AccessKeyID: identity.ak, SecretAccessKey: identity.sk, MaxMessageBytes: 16 << 20})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		before := leader.authority.RaftStatus()
		q := raft.Request{Operation: "vote", ClusterID: "fixed-group", ConfigHash: before.ConfigHash, NodeID: "a", Term: before.Term + 100}
		var resp raft.Response
		err = client.Call(ctx, "authority.raft", q, &resp)
		_ = client.Close()
		cancel()
		if err == nil {
			t.Fatal("unconfigured or wrong-role physical identity entered consensus")
		}
		if after := leader.authority.RaftStatus(); after.Term != before.Term {
			t.Fatalf("unauthorized caller changed consensus term: %d -> %d", before.Term, after.Term)
		}
	}
}

func TestWeightedAuthorityConcurrentPreparationUsesAppliedPrefix(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	weightedAuthorityPut(t, leader, "counter", "")
	const count = 12
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	errs := make(chan error, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- leader.engine.Update(ctx, func(tx meta.Tx) error {
				old, err := tx.Get([]byte("values"), []byte("counter"))
				if err != nil {
					return err
				}
				return tx.Put([]byte("values"), []byte("counter"), append(old, 'x'))
			})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := value(t, leader.base, "counter"); got != strings.Repeat("x", count) {
		t.Fatalf("lost concurrent native update: %q", got)
	}
	expected := leader.authority.Status()
	if expected.Applied != count+1 {
		t.Fatalf("wrong business sequence after concurrent prepare: %+v", expected)
	}
	for _, m := range f.members {
		node := f.nodes[m.ID]
		awaitWeightedAuthority(t, func() bool {
			s := node.authority.Status()
			return s.Applied == expected.Applied && s.HeadHash == expected.HeadHash
		})
		if got := value(t, node.base, "counter"); len(got) != count {
			t.Fatalf("replica %s counter=%q", m.ID, got)
		}
	}
}

func TestWeightedAuthorityNormalApplyGapKeepsActivationAndBlocksReads(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	weightedAuthorityPut(t, leader, "initial", "stable")
	before := leader.authority.Status()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	leader.base.blockMu.Lock()
	leader.base.block = release
	leader.base.entered = entered
	leader.base.blockMu.Unlock()
	write := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		write <- leader.engine.Update(ctx, func(tx meta.Tx) error {
			return tx.Put([]byte("values"), []byte("pending"), []byte("durable-after-release"))
		})
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("native Apply did not reach controlled gap")
	}
	during := leader.authority.Status()
	if !during.Active || !during.Ready || during.Last <= during.Applied || during.Activation != before.Activation {
		t.Fatalf("normal pending Apply deactivated service: %+v", during)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	err := leader.authority.Check(ctx)
	cancel()
	if err == nil {
		t.Fatal("read barrier crossed unapplied native transaction")
	}
	if after := leader.authority.Status(); !after.Active || after.Activation != before.Activation {
		t.Fatalf("blocked read retired normal active runtime: %+v", after)
	}
	close(release)
	if err := <-write; err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	err = leader.authority.Check(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if after := leader.authority.Status(); after.Activation != before.Activation {
		t.Fatal("successful native Apply forced a cache restart")
	}
}

func TestWeightedAuthorityMigrationFenceStopsReactivationUntilClear(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	s := leader.authority.Status()
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: "11111111111111111111111111111111", AuthorityMigrationID: "22222222222222222222222222222222", NativeMigrationID: "33333333333333333333333333333333",
		Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1},
		Source: cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1,
			ClusterID: s.ClusterID, NodeID: s.NodeID, Incarnation: s.Incarnation, Epoch: s.Epoch,
			Last: s.Last, Committed: s.Committed, Applied: s.Applied, HeadHash: s.HeadHash},
	}
	if err := leader.authority.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	activation := leader.authority.Status().Activation
	awaitWeightedAuthority(t, func() bool { return !leader.authority.Status().Active })
	time.Sleep(350 * time.Millisecond)
	if status := leader.authority.Status(); status.Active || status.Activation != activation {
		t.Fatalf("weighted runtime reactivated while migration fence was durable: %+v", status)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	if err := leader.authority.Check(ctx); !errors.Is(err, cm.ErrMigrationFenced) {
		cancel()
		t.Fatalf("fenced weighted check err=%v", err)
	}
	cancel()
	if err := leader.authority.ClearMigrationFence(context.Background(), fence.MigrationID); err != nil {
		t.Fatal(err)
	}
	awaitWeightedAuthority(t, func() bool { return leader.authority.Status().Active })
}

func TestWeightedAuthorityCrossEngineFenceMixedVotersAndLeaderReplacement(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	weightedAuthorityPut(t, leader, "before", "durable")
	s := leader.authority.Status()
	var oldVoter *weightedAuthorityNode
	for _, member := range f.members {
		if f.nodes[member.ID] != leader {
			oldVoter = f.nodes[member.ID]
			break
		}
	}
	oldVoter.hideCrossEngineCapability.Store(true)
	fence := cm.MigrationFence{Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineWeightedRaft, Version: cm.EngineVersionV1},
		Source: cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: s.ClusterID, NodeID: s.NodeID,
			Incarnation: s.Incarnation, Epoch: s.Epoch, Last: s.Last, Committed: s.Committed, Applied: s.Applied, HeadHash: s.HeadHash}}
	if err := leader.authority.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatalf("same-engine mixed advertisement: %v", err)
	}
	awaitWeightedAuthority(t, func() bool {
		for _, member := range f.members {
			if _, ok := f.nodes[member.ID].authority.MigrationFence(); !ok {
				return false
			}
		}
		return true
	})
	if err := leader.authority.ClearMigrationFence(context.Background(), fence.MigrationID); err != nil {
		t.Fatal(err)
	}
	leader = f.leader("a", "b", "c")
	awaitWeightedAuthority(t, func() bool {
		for _, member := range f.members {
			if _, ok := f.nodes[member.ID].authority.MigrationFence(); ok {
				return false
			}
		}
		return true
	})
	fence.Destination = cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1}
	before := leader.authority.RaftStatus()
	if err := leader.authority.InstallMigrationFence(context.Background(), fence); !errors.Is(err, cm.ErrNotReady) {
		t.Fatalf("missing cross-engine capability: %v", err)
	}
	if after := leader.authority.RaftStatus(); after.Last != before.Last || after.Commit != before.Commit {
		t.Fatalf("capability refusal appended control: before=%+v after=%+v", before, after)
	}
	if err := leader.authority.Check(context.Background()); err != nil {
		t.Fatalf("definite refusal disabled source: %v", err)
	}
	oldVoter.hideCrossEngineCapability.Store(false)
	if err := leader.authority.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	awaitWeightedAuthority(t, func() bool {
		for _, member := range f.members {
			got, ok := f.nodes[member.ID].authority.MigrationFence()
			if !ok || got != fence {
				return false
			}
		}
		return true
	})
	for _, member := range f.members {
		node := f.nodes[member.ID]
		if err := node.authority.Check(context.Background()); !errors.Is(err, cm.ErrMigrationFenced) {
			t.Fatalf("%s fenced read: %v", member.ID, err)
		}
		if _, err := node.authority.Commit(context.Background(), "namespace", []byte("forbidden")); !errors.Is(err, cm.ErrMigrationFenced) {
			t.Fatalf("%s fenced write: %v", member.ID, err)
		}
	}
	leaderID := leader.authority.Status().NodeID
	f.stop(leaderID)
	var replacement *weightedAuthorityNode
	awaitWeightedAuthority(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, node := range f.nodes {
			if node != nil && node.authority.RaftStatus().Role == "leader" {
				replacement = node
				return true
			}
		}
		return false
	})
	if err := replacement.authority.Check(context.Background()); !errors.Is(err, cm.ErrMigrationFenced) {
		t.Fatalf("replacement lost fence: %v", err)
	}
	if err := replacement.authority.ClearMigrationFence(context.Background(), fence.MigrationID); err != nil {
		t.Fatal(err)
	}
	awaitWeightedAuthority(t, func() bool { return replacement.authority.Status().Active })
	weightedAuthorityPut(t, replacement, "after-clear", "accepted")
}

func TestWeightedRelocatableReleaseRequiresAllVotersAndReprobesNewTerm(t *testing.T) {
	f := newWeightedAuthorityCluster(t, true)
	leader := f.leader("a", "b", "c")
	awaitWeightedAuthority(t, func() bool {
		s := leader.authority.Status()
		return s.Active && s.Ready && s.Last == s.Committed && s.Applied == s.Committed
	})
	var follower *weightedAuthorityNode
	for _, member := range f.members {
		if f.nodes[member.ID] != leader {
			follower = f.nodes[member.ID]
			break
		}
	}
	if follower == nil {
		t.Fatal("no follower found")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	if follower.authority.RelocatableReleaseReady(ctx) {
		cancel()
		t.Fatal("follower reported relocatable-release readiness")
	}
	cancel()

	follower.hideRelocatableCapability.Store(true)
	before := leader.authority.RaftStatus()
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	if leader.authority.RelocatableReleaseReady(ctx) {
		cancel()
		t.Fatal("leader accepted a mixed voter set missing relocatable-release v1")
	}
	cancel()
	after := leader.authority.RaftStatus()
	if after.Last != before.Last || after.Commit != before.Commit {
		t.Fatalf("capability refusal appended raft entries: before=%+v after=%+v", before, after)
	}

	follower.hideRelocatableCapability.Store(false)
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	if !leader.authority.RelocatableReleaseReady(ctx) {
		cancel()
		t.Fatal("leader did not become ready after every voter advertised relocatable-release v1")
	}
	cancel()

	follower.hideReleaseBatchCapability.Store(true)
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	if leader.authority.RelocatableReleaseBatchReady(ctx) {
		cancel()
		t.Fatal("leader accepted a mixed voter set missing relocatable-release v4")
	}
	if !leader.authority.RelocatableReleaseReady(ctx) {
		cancel()
		t.Fatal("v4 refusal disturbed the already ready v3 release path")
	}
	cancel()
	follower.hideReleaseBatchCapability.Store(false)
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	if !leader.authority.RelocatableReleaseBatchReady(ctx) {
		cancel()
		t.Fatal("leader did not become ready after every voter advertised relocatable-release v4")
	}
	cancel()

	oldLeaderID := leader.authority.Status().NodeID
	f.stop(oldLeaderID)
	replacement := f.leader("a", "b", "c")
	if replacement == nil || replacement == leader {
		t.Fatal("did not observe a replacement leader")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	if replacement.authority.RelocatableReleaseReady(ctx) {
		cancel()
		t.Fatal("replacement enabled relocatable releases while one voter was down")
	}
	cancel()
	f.start(oldLeaderID, false)
	awaitWeightedAuthority(t, func() bool {
		s := replacement.authority.Status()
		return s.Role == cm.Leader && s.Active && s.Last == s.Committed && s.Applied == s.Committed
	})
	ready := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
		ready = replacement.authority.RelocatableReleaseReady(ctx)
		cancel()
		if ready {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ready {
		s := replacement.authority.Status()
		t.Fatalf("replacement leader did not become ready after the third voter rejoined: status=%+v", s)
	}
	restarted := f.nodes[oldLeaderID]
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	if restarted.authority.RelocatableReleaseReady(ctx) {
		cancel()
		t.Fatal("rejoined follower reported relocatable-release readiness")
	}
	cancel()
}
