package clustergateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func testGateway(t *testing.T, configure func(*Config)) (*Gateway, *httptest.Server) {
	t.Helper()
	s := httptest.NewUnstartedServer(nil)
	cfg := Config{Advertise: "http://" + s.Listener.Addr().String(), SyncInterval: 15 * time.Millisecond, Timeout: 200 * time.Millisecond}
	if configure != nil {
		configure(&cfg)
	}
	g, err := New(cfg)
	if err != nil {
		_ = s.Listener.Close()
		t.Fatal(err)
	}
	s.Config.Handler = g
	s.Start()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.Run(ctx) }()
	eventually(t, func() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.running })
	t.Cleanup(func() {
		cancel()
		_ = g.Close()
		s.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return g, s
}

func eventually(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("gateway state did not converge")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func responseBody(t *testing.T, address string) (int, string) {
	t.Helper()
	client := http.Client{Timeout: time.Second}
	r, err := client.Get(address)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	data, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	return r.StatusCode, string(data)
}

func TestSymmetricMeshConvergesAndRoutesServicesByOwner(t *testing.T) {
	a, as := testGateway(t, nil)
	b, bs := testGateway(t, nil)
	c, cs := testGateway(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := Join(ctx, as.URL, bs.URL, ""); err != nil {
		t.Fatal(err)
	}
	if len(a.State().Peers) != 1 || len(b.State().Peers) != 1 {
		t.Fatal("join did not publish both peer directions")
	}
	if err := Join(ctx, cs.URL, bs.URL, ""); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		return len(a.State().Peers) == 2 && len(b.State().Peers) == 2 && len(c.State().Peers) == 2
	})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(KeyHeader) != "" {
			t.Error("mesh key leaked to application")
		}
		fmt.Fprint(w, r.URL.Path)
	}))
	defer backend.Close()
	for _, r := range []Registration{
		{ID: "auth", Kind: "auth", Role: "leader", Endpoint: backend.URL, ClusterID: "cluster"},
		{ID: "meta-a", Kind: "meta", Endpoint: backend.URL, ClusterID: "cluster", Role: "leader", Epoch: 2},
		{ID: "data-1", Kind: "data", Endpoint: backend.URL, ClusterID: "cluster"},
		{ID: "compute-1", Kind: "compute", Endpoint: backend.URL, ClusterID: "cluster"},
	} {
		if _, err := Register(ctx, bs.URL, r, ""); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool { return len(a.State().Services) == 4 && len(c.State().Services) == 4 })
	for path, want := range map[string]string{"/v1/auth/control": "/v1/auth/control", "/v1/control": "/v1/control", "/nodes/data-1/v1/data/object": "/v1/data/object", "/nodes/compute-1/v1/compute/encode": "/v1/compute/encode"} {
		status, body := responseBody(t, as.URL+path)
		if status != 200 || body != want {
			t.Fatalf("route %s status=%d body=%q want=%q", path, status, body, want)
		}
	}
	state, err := Discover(ctx, cs.URL, "")
	if err != nil || len(state.Services) != 4 {
		t.Fatalf("discover: %+v %v", state, err)
	}
	if status, _ := responseBody(t, cs.URL+"/healthz"); status != 200 {
		t.Fatal("gateway health must describe gateway readiness")
	}
}

func TestGossipNeverRenewsServiceLease(t *testing.T) {
	configure := func(c *Config) { c.Lease = 250 * time.Millisecond }
	a, as := testGateway(t, configure)
	b, bs := testGateway(t, configure)
	if err := a.Join(context.Background(), bs.URL); err != nil {
		t.Fatal(err)
	}
	want, err := b.Register(Registration{ID: "data", Kind: "data", ClusterID: "cluster", Endpoint: "http://127.0.0.1:1", TTL: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(a.State().Services) == 1 })
	if got := a.State().Services[0]; !got.Expires.Equal(want.Expires) {
		t.Fatal("forwarded lease expiry changed")
	}
	eventually(t, func() bool { return len(a.State().Services) == 0 && len(b.State().Services) == 0 })
	// Peers continue exchanging after expiry, without resurrecting the lease.
	time.Sleep(50 * time.Millisecond)
	if len(a.State().Services) != 0 || len(b.State().Services) != 0 {
		t.Fatal("expired service resurrected")
	}
	if status, _ := responseBody(t, as.URL+"/nodes/data/v1/data/object"); status != 503 {
		t.Fatal("expired data lease routed")
	}
}

func TestPeerPersistenceAndBootstrapSeeds(t *testing.T) {
	_, peer := testGateway(t, nil)
	path := filepath.Join(t.TempDir(), "gateway-state.json")
	cfg := Config{Advertise: "http://127.0.0.1:49110", StatePath: path, SyncInterval: 15 * time.Millisecond, Timeout: 200 * time.Millisecond}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Join(context.Background(), peer.URL); err != nil {
		t.Fatal(err)
	}
	_ = g.Close()
	reopened, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if state := reopened.State(); len(state.Peers) != 1 || state.Peers[0] != peer.URL {
		t.Fatalf("lost peers on restart: %+v", state)
	}
	var persisted []string
	seeded, seeds := testGateway(t, func(c *Config) {
		c.Peers = []string{peer.URL}
		c.OnPeers = func(peers []string) error { persisted = append([]string(nil), peers...); return nil }
	})
	eventually(t, func() bool { return len(seeded.State().Peers) >= 2 })
	seeded.mu.Lock()
	count := len(persisted)
	seeded.mu.Unlock()
	if count < 2 {
		t.Fatal("discovered peer set was not persisted through callback")
	}
	if status, _ := responseBody(t, seeds.URL+"/healthz"); status != 200 {
		t.Fatal(status)
	}
}

func TestPersistenceFailureRejectsJoinAndClusterMixing(t *testing.T) {
	_, peer := testGateway(t, nil)
	g, err := New(Config{Advertise: "http://127.0.0.1:49111", OnPeers: func([]string) error { return errors.New("disk full") }})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if err := g.Join(context.Background(), peer.URL); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("join hid persistence failure: %v", err)
	}
	if len(g.State().Peers) != 0 {
		t.Fatal("failed local persist published peers")
	}
	a, _ := testGateway(t, func(c *Config) { c.ClusterID = "cluster-a" })
	_, other := testGateway(t, func(c *Config) { c.ClusterID = "cluster-b" })
	if err := a.Join(context.Background(), other.URL); err == nil {
		t.Fatal("joined unrelated storage clusters")
	}
}

func TestMeshKeyAndFollowerExclusionAndLoopGuard(t *testing.T) {
	g, s := testGateway(t, func(c *Config) { c.Key = "mesh-secret" })
	if _, err := Discover(context.Background(), s.URL, ""); err == nil {
		t.Fatal("management accepted missing mesh key")
	}
	if _, err := Discover(context.Background(), s.URL, "mesh-secret"); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Register(Registration{ID: "standby", Kind: "meta", Role: "follower", ClusterID: "cluster", Endpoint: s.URL}); err != nil {
		t.Fatal(err)
	}
	if status, _ := responseBody(t, s.URL+"/v1/control"); status != 503 {
		t.Fatal("routed client RPC to follower")
	}
	if _, err := g.Register(Registration{ID: "primary", Kind: "meta", Role: "leader", ClusterID: "cluster", Endpoint: s.URL}); err != nil {
		t.Fatal(err)
	}
	if status, _ := responseBody(t, s.URL+"/v1/control"); status != 508 {
		t.Fatal("failed to reject a self-routing service")
	}
}

func TestWebSocketUpgradeAndRequestCancellationAcrossPeers(t *testing.T) {
	started := make(chan struct{}, 1)
	canceled := make(chan struct{}, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/wait" {
			started <- struct{}{}
			<-r.Context().Done()
			canceled <- struct{}{}
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		kind, data, err := conn.Read(r.Context())
		if err == nil {
			_ = conn.Write(r.Context(), kind, data)
		}
	}))
	defer backend.Close()
	a, as := testGateway(t, nil)
	b, bs := testGateway(t, nil)
	if err := a.Join(context.Background(), bs.URL); err != nil {
		t.Fatal(err)
	}
	for _, r := range []Registration{{ID: "auth", Kind: "auth", Role: "leader", ClusterID: "cluster", Endpoint: backend.URL}, {ID: "meta", Kind: "meta", Role: "leader", ClusterID: "cluster", Endpoint: backend.URL}} {
		if _, err := b.Register(r); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool { return len(a.State().Services) == 2 })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, as.URL+"/v1/auth/control", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, websocket.MessageBinary, []byte("opaque signed control")); err != nil {
		t.Fatal(err)
	}
	_, data, err := conn.Read(ctx)
	if err != nil || string(data) != "opaque signed control" {
		t.Fatalf("proxied WS data=%q err=%v", data, err)
	}
	_ = conn.CloseNow()
	call, abort := context.WithCancel(context.Background())
	request, _ := http.NewRequestWithContext(call, http.MethodGet, as.URL+"/wait", nil)
	var completed atomic.Bool
	done := make(chan error, 1)
	go func() {
		r, err := http.DefaultClient.Do(request)
		if r != nil {
			_ = r.Body.Close()
		}
		completed.Store(true)
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("request never reached service")
	}
	abort()
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("cancellation did not reach remote service")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled request succeeded")
		}
	case <-ctx.Done():
		t.Fatal("client request leaked")
	}
	if !completed.Load() {
		t.Fatal("request goroutine leaked")
	}
}
