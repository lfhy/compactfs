package gw

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

func TestGatewayRegionConfigurationAndCLIOverride(t *testing.T) {
	directory := serviceConfigHome(t)
	serviceConfigWrite(t, filepath.Join(directory, "gateway.toml"), "[gateway]\nregion = 'west'\n")
	c := &Command{}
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
			c := &Command{}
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
