package cmd

import (
	"context"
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
