package clustergateway

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestAuthorityRoutingFollowsTermAndExcludesFollowers(t *testing.T) {
	for _, kind := range []string{"meta", "auth"} {
		t.Run(kind, func(t *testing.T) {
			old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "old") }))
			defer old.Close()
			fresh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "new") }))
			defer fresh.Close()
			g, server := testGateway(t, func(c *Config) { c.Upstream = old.URL; c.Lease = time.Second })
			path := "/v1/control"
			if kind == "auth" {
				path = "/v1/auth/control"
			}
			register := func(id, role, endpoint string, term uint64, ttl time.Duration) {
				t.Helper()
				if _, err := g.Register(Registration{ID: id, Kind: kind, Role: role, Endpoint: endpoint, ClusterID: "cluster", Epoch: 3, Term: term, TTL: ttl}); err != nil {
					t.Fatal(err)
				}
			}
			register("a", "leader", old.URL, 1, 0)
			if status, body := responseBody(t, server.URL+path); status != 200 || body != "old" {
				t.Fatalf("initial route: %d %q", status, body)
			}
			register("b", "follower", fresh.URL, 2, 30*time.Millisecond)
			if status, _ := responseBody(t, server.URL+path); status != 503 {
				t.Fatal("higher term follower did not suppress old leader and upstream")
			}
			eventually(t, func() bool { return len(g.State().Services) == 1 })
			register("a", "leader", old.URL, 1, 0)
			if status, _ := responseBody(t, server.URL+path); status != 503 {
				t.Fatal("expired follower allowed routing to an older term")
			}
			register("b", "leader", fresh.URL, 2, 0)
			if status, body := responseBody(t, server.URL+path); status != 200 || body != "new" {
				t.Fatalf("new leader route: %d %q", status, body)
			}
			register("b", "follower", fresh.URL, 2, 0)
			if status, _ := responseBody(t, server.URL+path); status != 503 {
				t.Fatal("same-term stepdown still routes")
			}
		})
	}
}

func TestAuthorityTermSurvivesLeaseExpiryGossipAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	g, server := testGateway(t, func(c *Config) { c.StatePath = path; c.Lease = time.Second })
	if _, err := g.Register(Registration{ID: "meta-b", Kind: "meta", Role: "follower", Endpoint: "http://127.0.0.1:1", ClusterID: "cluster", Epoch: 4, Term: 19, TTL: 20 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Register(Registration{ID: "auth-b", Kind: "auth", Role: "follower", Endpoint: "http://127.0.0.1:1", ClusterID: "cluster", Epoch: 2, Term: 7, TTL: 20 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(g.State().Services) == 0 })
	peer, _ := testGateway(t, nil)
	if err := peer.Join(context.Background(), server.URL); err != nil {
		t.Fatal(err)
	}
	for _, found := range []*Gateway{g, peer} {
		if got := found.State().Authorities; got["meta"].Term != 19 || got["auth"].Term != 7 {
			t.Fatalf("lost authority floors: %+v", got)
		}
	}
	reopened, err := New(Config{Advertise: server.URL, StatePath: path, Lease: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.State(); len(got.Services) != 0 || got.Authorities["meta"].Term != 19 || got.Authorities["auth"].Term != 7 {
		t.Fatalf("bad restored discovery: %+v", got)
	}
}

func TestAuthorityMergeTermPrecedesWallClockVersion(t *testing.T) {
	g, _ := testGateway(t, nil)
	state := State{Version: ProtocolVersion, Address: "http://127.0.0.1:40101", ClusterID: "cluster", Services: []Service{{ID: "meta-a", Kind: "meta", Role: "follower", Epoch: 2, Term: 8, Version: 1, ClusterID: "cluster", Endpoint: "http://127.0.0.1:40102", Owner: "http://127.0.0.1:40101", Expires: time.Now().Add(time.Second)}}}
	if err := g.merge(state); err != nil {
		t.Fatal(err)
	}
	state.Services[0].Term, state.Services[0].Role, state.Services[0].Version = 7, "leader", math.MaxUint64
	if err := g.merge(state); err != nil {
		t.Fatal(err)
	}
	if got := g.State().Services[0]; got.Term != 8 || got.Role != "follower" {
		t.Fatalf("stale wall clock displaced a higher term: %+v", got)
	}
	if _, err := g.Register(Registration{ID: "meta-a", Kind: "meta", Role: "leader", Epoch: 2, Term: 7, Endpoint: "http://127.0.0.1:40102", ClusterID: "cluster"}); err == nil {
		t.Fatal("stale direct registration accepted")
	}
	if _, err := g.Register(Registration{ID: "auth", Kind: "auth", Endpoint: "http://127.0.0.1:40102", ClusterID: "cluster"}); err == nil {
		t.Fatal("Auth missing leadership role accepted")
	}
}

func partitionGateway(t *testing.T) (*Gateway, *httptest.Server, *atomic.Bool) {
	t.Helper()
	server := httptest.NewUnstartedServer(nil)
	g, err := New(Config{Advertise: "http://" + server.Listener.Addr().String(), SyncInterval: 10 * time.Millisecond, Timeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	partition := new(atomic.Bool)
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == ManagementPrefix+"exchange" && partition.Load() {
			http.Error(w, "partition", http.StatusServiceUnavailable)
			return
		}
		g.ServeHTTP(w, r)
	})
	server.Start()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.Run(ctx) }()
	eventually(t, func() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.running })
	t.Cleanup(func() {
		cancel()
		_ = g.Close()
		server.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return g, server, partition
}

func TestGatewayPartitionHealsToHighestObservedLeaderTerm(t *testing.T) {
	a, as, ap := partitionGateway(t)
	b, bs, bp := partitionGateway(t)
	c, cs, cp := partitionGateway(t)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "new leader") }))
	defer backend.Close()
	if err := a.Join(context.Background(), bs.URL); err != nil {
		t.Fatal(err)
	}
	if err := b.Join(context.Background(), cs.URL); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		return len(a.State().Peers) == 2 && len(b.State().Peers) == 2 && len(c.State().Peers) == 2
	})
	// Every exchange endpoint is partitioned, while application traffic remains
	// possible. Discovery must converge after healing without replaying requests.
	ap.Store(true)
	bp.Store(true)
	cp.Store(true)
	if _, err := a.Register(Registration{ID: "meta-a", Kind: "meta", Role: "leader", Epoch: 1, Term: 1, Endpoint: "http://127.0.0.1:1", ClusterID: "cluster"}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Register(Registration{ID: "meta-b", Kind: "meta", Role: "follower", Epoch: 1, Term: 2, Endpoint: backend.URL, ClusterID: "cluster"}); err != nil {
		t.Fatal(err)
	}
	if status, _ := responseBody(t, bs.URL+"/v1/control"); status != 503 {
		t.Fatal("follower accepted during partition")
	}
	if _, err := c.Register(Registration{ID: "meta-c", Kind: "meta", Role: "leader", Epoch: 1, Term: 2, Endpoint: backend.URL, ClusterID: "cluster"}); err != nil {
		t.Fatal(err)
	}
	ap.Store(false)
	bp.Store(false)
	cp.Store(false)
	eventually(t, func() bool { return a.State().Authorities["meta"].Term == 2 && len(a.State().Services) == 3 })
	for _, address := range []string{as.URL, bs.URL, cs.URL} {
		if status, body := responseBody(t, address+"/v1/control"); status != 200 || body != "new leader" {
			t.Fatalf("healed route %s: %d %q", address, status, body)
		}
	}
}
