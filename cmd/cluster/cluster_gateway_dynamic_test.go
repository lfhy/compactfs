package clustercli

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/clustergateway"
)

func TestDynamicGatewayRegistrationPublishesLiveRoleAndTerm(t *testing.T) {
	httpServer := httptest.NewUnstartedServer(nil)
	gw, err := clustergateway.New(clustergateway.Config{Advertise: "http://" + httpServer.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	httpServer.Config.Handler = gw
	httpServer.Start()
	defer httpServer.Close()
	var registration atomic.Pointer[clustergateway.Registration]
	registration.Store(&clustergateway.Registration{ID: "meta-a", Kind: "meta", Role: "leader", Term: 1, Endpoint: "http://127.0.0.1:7410", ClusterID: "cluster"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := registerGatewayServiceInterval(ctx, httpServer.URL, "", func() clustergateway.Registration { return *registration.Load() }, 10*time.Millisecond)
	defer stop()
	waitNodeCondition(t, func() bool { return len(gw.State().Services) == 1 })
	registration.Store(&clustergateway.Registration{ID: "meta-a", Kind: "meta", Role: "follower", Term: 2, Endpoint: "http://127.0.0.1:7410", ClusterID: "cluster"})
	waitNodeCondition(t, func() bool {
		state := gw.State()
		return len(state.Services) == 1 && state.Services[0].Role == "follower" && state.Services[0].Term == 2 && state.Authorities["meta"].Term == 2
	})
	stop()
	// Stop joins the callback/HTTP ownership and remains safe to call again.
	registration.Store(nil)
}

func TestGatewayRegionConfigurationAndCLIOverride(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "gateway.toml"), "[gateway]\nregion = 'west'\n")
	c := &gwCommand{}
	if err := c.Init(); err != nil || c.region != "west" {
		t.Fatalf("configured region=%q err=%v", c.region, err)
	}
	if err := c.Init("--region", "east"); err != nil || c.region != "east" {
		t.Fatalf("CLI region=%q err=%v", c.region, err)
	}
}

func TestGatewayStartsWithoutRegion(t *testing.T) {
	for _, tc := range []struct {
		name, config string
		args         []string
	}{
		{name: "omitted"},
		{name: "empty-config", config: "[gateway]\nregion = ''\n"},
		{name: "clear-config-from-cli", config: "[gateway]\nregion = 'west'\n", args: []string{"--region="}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := serviceConfigHome(t)
			if tc.config != "" {
				serviceConfigWrite(t, filepath.Join(directory, "gateway.toml"), tc.config)
			}
			address := backupFreeAddress(t)
			_, port, err := net.SplitHostPort(address)
			if err != nil {
				t.Fatal(err)
			}
			c := &gwCommand{}
			if err = c.Init(append([]string{"--port", port}, tc.args...)...); err != nil {
				t.Fatal(err)
			}
			if c.region != "" {
				t.Fatalf("expected unspecified region, got %q", c.region)
			}
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("X-Test-Meta", "ready")
			}))
			t.Cleanup(backend.Close)
			startBackupService(t, c.run)
			endpoint := "http://" + address
			backupWaitReady(t, endpoint)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err = clustergateway.Register(ctx, endpoint, clustergateway.Registration{ID: "meta", Kind: "meta", Role: "leader", Endpoint: backend.URL, ClusterID: "cluster"}, "")
			if err != nil {
				t.Fatal(err)
			}
			state, err := clustergateway.Discover(ctx, endpoint, "")
			if err != nil || state.Region != "" || len(state.Services) != 1 || state.Services[0].Region != "" {
				t.Fatalf("unregional service discovery: %+v / %v", state, err)
			}
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/v1/control", nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK || response.Header.Get("X-Test-Meta") != "ready" {
				t.Fatal("gateway without region could not reach its registered service")
			}
		})
	}
}

func TestDynamicGatewayPublishesChangeBeforeRenewalWithoutPollingHTTP(t *testing.T) {
	server := httptest.NewUnstartedServer(nil)
	gateway, err := clustergateway.New(clustergateway.Config{Advertise: "http://" + server.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()
	var calls atomic.Int64
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); gateway.ServeHTTP(w, r) })
	server.Start()
	defer server.Close()
	var current atomic.Pointer[clustergateway.Registration]
	current.Store(&clustergateway.Registration{ID: "meta", Kind: "meta", Role: "leader", Term: 1, ClusterID: "cluster", Endpoint: "http://127.0.0.1:7410"})
	stop := registerGatewayServiceInterval(context.Background(), server.URL, "", func() clustergateway.Registration { return *current.Load() }, time.Hour)
	defer stop()
	waitNodeCondition(t, func() bool { return calls.Load() == 1 })
	current.Store(&clustergateway.Registration{ID: "meta", Kind: "meta", Role: "follower", Term: 2, ClusterID: "cluster", Endpoint: "http://127.0.0.1:7410"})
	waitNodeCondition(t, func() bool { return gateway.State().Authorities["meta"].Term == 2 })
	time.Sleep(220 * time.Millisecond)
	if count := calls.Load(); count != 2 {
		t.Fatalf("stable local polling generated extra HTTP renewals: %d", count)
	}
}
