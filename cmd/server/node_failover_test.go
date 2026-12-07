package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

func TestNodeMetaEndpointsIncludesSeedsAndGateway(t *testing.T) {
	c := &Command{metaServer: "http://cli:7410/", gatewayOptions: conf.GatewayOptions{Gateway: "http://gateway:7420", Explicit: true}}
	got, err := c.nodeMetaEndpoints(cluster.Config{MetaServer: "http://first:7410", MetaServers: []string{"http://first:7410/", "http://second:7410"}})
	want := []string{"http://cli:7410/v1/control", "http://first:7410/v1/control", "http://second:7410/v1/control", "http://gateway:7420/v1/control"}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("endpoints=%v err=%v", got, err)
	}
	if _, err := c.nodeMetaEndpoints(cluster.Config{MetaServers: []string{"garbage"}}); err == nil {
		t.Fatal("invalid discovery seed accepted")
	}
}

func TestNodeRegistrationRetryLogIsRateLimited(t *testing.T) {
	base := time.Unix(100, 0)
	var log nodeRegistrationRetryLog
	allowed, suppressed := log.allow(base)
	if !allowed || suppressed != 0 {
		t.Fatal("first retry diagnostic was suppressed")
	}
	if allowed, _ := log.allow(base.Add(999 * time.Millisecond)); allowed {
		t.Fatal("retry diagnostic was emitted before its interval")
	}
	allowed, suppressed = log.allow(base.Add(time.Second))
	if !allowed || suppressed != 1 {
		t.Fatal("retry diagnostic did not resume after its interval")
	}
	log.reset()
	if allowed, suppressed = log.allow(base.Add(time.Second)); !allowed || suppressed != 0 {
		t.Fatalf("reset did not expose the next failure: allowed=%t suppressed=%d", allowed, suppressed)
	}
}

func nodeFailoverConfig(t *testing.T) (cluster.Config, *cluster.PersistentGate) {
	t.Helper()
	const secret = "0123456789abcdef0123456789abcdef"
	cfg := cluster.Config{Role: "data", ClusterID: "discovery", NodeID: "data-1", MetaNodeID: "meta", AccessKeyID: "node-ak", SecretAccessKey: secret, AuthEpoch: 1, Incarnation: "generation", OwnKeys: &cluster.NodeKeys{TokenKey: secret, SecretKey: "1123456789abcdef0123456789abcdef", ReceiptKey: "2123456789abcdef0123456789abcdef"}}
	gate, err := cluster.OpenPersistentGate(filepath.Join(t.TempDir(), "gate.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, gate
}

type nodeRegistrationMeta struct {
	server                *httptest.Server
	leader                atomic.Bool
	registers, heartbeats atomic.Int64
	registration          atomic.Pointer[cluster.NodeRegistration]
}

func newNodeRegistrationMeta(t *testing.T, cfg cluster.Config) *nodeRegistrationMeta {
	t.Helper()
	f := &nodeRegistrationMeta{}
	registry, err := cluster.NewRegistry(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID,
		Keys: map[string]cluster.Identity{cfg.AccessKeyID: {Principal: cfg.NodeID, SecretAccessKey: cfg.SecretAccessKey, Roles: []string{"node"}}},
		Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method != "node.register" && method != "node.heartbeat" {
				t.Errorf("unexpected replay method %s", method)
				return nil, cluster.Error(cluster.CodePermissionDenied, "not a lease operation")
			}
			if !f.leader.Load() {
				return nil, cluster.Error(cluster.CodeUnavailable, "not current leader")
			}
			if method == "node.register" {
				f.registers.Add(1)
			} else {
				f.heartbeats.Add(1)
			}
			var registration cluster.NodeRegistration
			if err := json.Unmarshal(raw, &registration); err != nil {
				return nil, err
			}
			f.registration.Store(&registration)
			return registry.Handle(ctx, p, method, raw)
		}})
	if err != nil {
		t.Fatal(err)
	}
	f.server = httptest.NewServer(rpc)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = rpc.Close(ctx)
		f.server.Close()
	})
	return f
}

func waitNodeCondition(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("node registration did not converge")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestNodeRegistrationMovesToNewLeaderOnExistingConnectionRejection(t *testing.T) {
	cfg, gate := nodeFailoverConfig(t)
	a, b := newNodeRegistrationMeta(t, cfg), newNodeRegistrationMeta(t, cfg)
	a.leader.Store(true)
	cfg.MetaServer, cfg.MetaServers = a.server.URL, []string{a.server.URL, b.server.URL}
	c := &Command{action: "data", heartbeat: 20 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	var lease atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.registerNode(ctx, cfg, cluster.NodeRegistration{NodeID: cfg.NodeID, StorageIncarnation: "disk-1", Endpoints: []string{"http://127.0.0.1:7441"}}, &lease, gate, nil)
	}()
	t.Cleanup(func() { cancel(); <-done })
	waitNodeCondition(t, func() bool {
		return a.registers.Load() > 0 && a.heartbeats.Load() > 0 && lease.Load() > time.Now().UnixNano()
	})
	a.leader.Store(false)
	b.leader.Store(true)
	waitNodeCondition(t, func() bool { return b.registers.Load() > 0 && b.heartbeats.Load() > 0 })
	if got := b.registers.Load(); got != 1 {
		t.Fatalf("fresh connection did not settle after re-registration: %d", got)
	}
}

func TestNodeRegistrationFindsLeaderViaGatewayAndCancelsHungSeed(t *testing.T) {
	cfg, gate := nodeFailoverConfig(t)
	fresh := newNodeRegistrationMeta(t, cfg)
	fresh.leader.Store(true)
	stalled := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer stalled.Close()
	gwHTTP := httptest.NewUnstartedServer(nil)
	gw, err := clustergateway.New(clustergateway.Config{Advertise: "http://" + gwHTTP.Listener.Addr().String(), Region: "west"})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	gwHTTP.Config.Handler = gw
	gwHTTP.Start()
	defer gwHTTP.Close()
	if _, err := gw.Register(clustergateway.Registration{ID: "meta-new", Kind: "meta", Role: "leader", ClusterID: cfg.ClusterID, Endpoint: fresh.server.URL, Term: 2}); err != nil {
		t.Fatal(err)
	}
	cfg.MetaServer = stalled.URL
	c := &Command{action: "compress", heartbeat: 30 * time.Millisecond, gatewayOptions: conf.GatewayOptions{Gateway: gwHTTP.URL, Explicit: true}}
	ctx, cancel := context.WithCancel(context.Background())
	var lease atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.registerNode(ctx, cfg, cluster.NodeRegistration{NodeID: cfg.NodeID, StorageIncarnation: "disk-1", Endpoints: []string{"http://127.0.0.1:7441"}}, &lease, gate, nil)
	}()
	defer func() { cancel(); <-done }()
	waitNodeCondition(t, func() bool { return fresh.heartbeats.Load() > 0 })
	registration := fresh.registration.Load()
	wantEndpoint, err := clustergateway.ServiceEndpoint(gwHTTP.URL, "compute", cfg.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	if registration == nil || registration.Region != "west" || !reflect.DeepEqual(registration.PublicEndpoints, []string{wantEndpoint}) {
		t.Fatalf("gateway region/route not learned: %+v", registration)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("node registration did not join on cancellation")
	}
}
