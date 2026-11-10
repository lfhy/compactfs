package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

const maintenanceTestSecret = "0123456789abcdef0123456789abcdef"

func maintenanceFixture(t *testing.T) maintenanceConfig {
	t.Helper()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	store, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(t.TempDir(), "placement.db"), Client: client, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return maintenanceConfig{Store: store, Serial: &sync.Mutex{}, Limits: clusterstore.MaintenanceOptions{Check: func(context.Context) error { return nil }, VerifyReceipt: func(clusterdata.Receipt) error { return nil }}}
}

func maintenanceRPCFixture(t *testing.T, cfg maintenanceConfig, wrap ...func(cluster.RPCHandler) cluster.RPCHandler) (string, func(string) *cluster.RPCClient) {
	t.Helper()
	handler, err := newMaintenanceHandler(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(wrap) != 0 {
		handler = wrap[0](handler)
	}
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "maintenance-cluster", NodeID: "meta", Keys: map[string]cluster.Identity{
		"admin":  {Principal: "admin", SecretAccessKey: maintenanceTestSecret, Roles: []string{"admin"}},
		"writer": {Principal: "alice", SecretAccessKey: maintenanceTestSecret, Roles: []string{"client"}},
	}, Handler: handler, PingInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := server.Close(ctx); err != nil {
			t.Error(err)
		}
		httpServer.Close()
	})
	dial := func(key string) *cluster.RPCClient {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		client, err := cluster.DialRPC(ctx, httpServer.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: "maintenance-cluster", NodeID: "meta", AccessKeyID: key, SecretAccessKey: maintenanceTestSecret})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	return httpServer.URL, dial
}

func TestMaintenanceRPCAdminBoundaryAndConcurrentCalls(t *testing.T) {
	cfg := maintenanceFixture(t)
	_, dial := maintenanceRPCFixture(t, cfg)
	admin, writer := dial("admin"), dial("writer")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var response maintenanceReply
	if err := writer.Call(ctx, "authority.maintenance", maintenanceRequest{Operation: "repair"}, &response); err == nil {
		t.Fatal("writer received maintenance authority")
	}
	for _, request := range []any{
		maintenanceRequest{Operation: "gc"},
		maintenanceRequest{Operation: "delete"},
		maintenanceRequest{Operation: "repair", MaxObjects: -1},
		map[string]any{"operation": "repair", "unchecked": true},
		maintenanceRequest{Operation: "repair", Cursor: "invalid/base64"},
	} {
		if err := admin.Call(ctx, "authority.maintenance", request, &response); err == nil {
			t.Fatalf("unsafe/invalid request accepted: %+v", request)
		}
	}
	var group sync.WaitGroup
	for i := range 24 {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			op := []string{"repair", "rebalance"}[i%2]
			var got maintenanceReply
			if err := admin.Call(ctx, "authority.maintenance", maintenanceRequest{Operation: op, MaxObjects: 1}, &got); err != nil || got.Error != "" || got.Operation != op || got.Maintenance == nil {
				t.Errorf("concurrent %s: %+v, %v", op, got, err)
			}
		}(i)
	}
	group.Wait()
}

func TestMaintenanceCursorIncludesNamespaceAndRejectsNoncanonicalValues(t *testing.T) {
	physical, err := clusterstore.ScopedKey("scope_a", "chunks/a")
	if err != nil {
		t.Fatal(err)
	}
	encoded := encodeMaintenanceCursor(physical)
	if strings.ContainsRune(encoded, 0) {
		t.Fatal("binary namespace prefix leaked into CLI cursor")
	}
	if got, err := decodeMaintenanceCursor(encoded); err != nil || got != physical {
		t.Fatalf("scoped cursor %q: %v", got, err)
	}
	for _, invalid := range []string{encoded + "=", "AA", strings.Repeat("a", 49<<10)} {
		if _, err := decodeMaintenanceCursor(invalid); err == nil {
			t.Fatalf("invalid cursor accepted: %q", invalid[:min(30, len(invalid))])
		}
	}
}

func TestMaintenanceSerialCancellationAndBackgroundStop(t *testing.T) {
	cfg := maintenanceFixture(t)
	var checks, reports atomic.Int64
	reported := make(chan struct{}, 4)
	cfg.Limits.Check = func(context.Context) error {
		checks.Add(1)
		if cfg.Serial.TryLock() {
			cfg.Serial.Unlock()
			return errors.New("operation omitted shared serial lock")
		}
		return nil
	}
	cfg.Report = func(_ string, _ any, err error) {
		if err != nil {
			t.Error(err)
		}
		reports.Add(1)
		reported <- struct{}{}
	}
	entered, exited := make(chan struct{}), make(chan struct{})
	_, dial := maintenanceRPCFixture(t, cfg, func(next cluster.RPCHandler) cluster.RPCHandler {
		return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
			close(entered)
			defer close(exited)
			return next(ctx, p, method, raw)
		}
	})
	admin := dial("admin")
	cfg.Serial.Lock() // Models a backup capture holding the shared serial lock.
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- admin.Call(ctx, "authority.maintenance", maintenanceRequest{Operation: "repair"}, nil)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("RPC did not enter server")
	}
	cancel()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("RPC bypassed backup serialization")
		}
	case <-time.After(time.Second):
		t.Fatal("RPC cancellation blocked")
	}
	// A client return only sends cancellation; wait until the real server handler
	// observes it before releasing Serial, otherwise it may enter maintenance.
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("server did not join canceled maintenance")
	}
	stop, err := startClusterMaintenance(context.Background(), cfg, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	stop() // Joins a worker waiting for Serial without needing unlock.
	if checks.Load() != 0 {
		t.Fatal("maintenance entered publication while backup held Serial")
	}
	cfg.Serial.Unlock()
	stop, err = startClusterMaintenance(context.Background(), cfg, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case <-reported:
		case <-time.After(time.Second):
			t.Fatal("background maintenance did not report")
		}
	}
	stop()
	stop()
	if reports.Load() != 2 || checks.Load() != 2 {
		t.Fatalf("background did not complete repair and rebalance: checks=%d reports=%d", checks.Load(), reports.Load())
	}
	if stop, err := startClusterMaintenance(context.Background(), maintenanceConfig{}, 0); err != nil {
		t.Fatal(err)
	} else {
		stop()
	}
}

func TestMaintainCLIConfigPriorityAndFailureReport(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg := maintenanceFixture(t)
	var fenced atomic.Bool
	cfg.Limits.Check = func(context.Context) error {
		if fenced.Load() {
			return errors.New("fenced maintenance writer")
		}
		return nil
	}
	base, _ := maintenanceRPCFixture(t, cfg)
	identity := cluster.Config{Version: 1, Role: "admin", ClusterID: "maintenance-cluster", Incarnation: "inc", MetaNodeID: "meta", MetaServer: base, AccessKeyID: "admin", SecretAccessKey: maintenanceTestSecret}
	identityPath := filepath.Join(t.TempDir(), "admin.json")
	raw, _ := json.Marshal(identity)
	if err := os.WriteFile(identityPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(t.TempDir(), "maintenance.toml")
	if err := os.WriteFile(configPath, []byte(fmt.Sprintf("[maintenance]\ncredentials = %q\noperation = 'rebalance'\nmax_objects = 7\nmax_bytes = '1MiB'\n[cluster]\ngw = '127.0.0.1:3'\n", identityPath)), 0600); err != nil {
		t.Fatal(err)
	}
	command := &maintainCommand{gatewayOptions: conf.GatewayOptions{Gateway: base, Explicit: true, FromCLI: true}}
	if err := command.Init("-c", configPath, "--operation", "repair", "--max-objects", "2"); err != nil {
		t.Fatal(err)
	}
	if command.operation != "repair" || command.maxObjects != 2 || command.maxBytesText != "1MiB" || command.server != base {
		t.Fatalf("TOML/CLI/global precedence: %+v", command)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var output bytes.Buffer
	if err := command.run(ctx, &output); err != nil || !strings.Contains(output.String(), `"maintenance"`) {
		t.Fatalf("CLI output %q err %v", output.String(), err)
	}
	fenced.Store(true)
	output.Reset()
	if err := command.run(ctx, &output); err == nil || !strings.Contains(err.Error(), "fenced") || !strings.Contains(output.String(), `"error":"fenced maintenance writer"`) {
		t.Fatalf("partial failure report %q err %v", output.String(), err)
	}
	identity.Role = "client"
	raw, _ = json.Marshal(identity)
	if err := os.WriteFile(identityPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := command.run(ctx, &output); err == nil || output.Len() != 0 {
		t.Fatal("CLI accepted non-admin offline identity")
	}
}

func TestDataCapacityMeasuredAndSaturated(t *testing.T) {
	node := cluster.NodeRegistration{CapacityBytes: 11, UsedBytes: 2, Weight: 3}
	if err := refreshDataCapacity(t.TempDir(), &node, 2.5, true); runtime.GOOS == "linux" {
		if err != nil || node.CapacityBytes == 0 || node.UsedBytes > node.CapacityBytes || node.Weight != 2.5 || !node.Draining {
			t.Fatalf("filesystem registration %+v err %v", node, err)
		}
	} else if err == nil {
		t.Fatal("unsupported platform claimed filesystem capacity")
	}
	before := node
	if err := refreshDataCapacity(t.TempDir(), &node, math.NaN(), false); err == nil || !reflect.DeepEqual(node, before) {
		t.Fatal("invalid weight modified registration")
	}
	if err := refreshDataCapacity(filepath.Join(t.TempDir(), "missing"), &node, 1, false); err == nil || !reflect.DeepEqual(node, before) {
		t.Fatal("failed stat modified registration")
	}
	var member clusterstore.Member
	applyStorageCapacity(&member, cluster.NodeRegistration{CapacityBytes: math.MaxUint64, UsedBytes: 1, Weight: 4, Draining: true})
	if member.Capacity != math.MaxInt64 || member.FreeBytes != math.MaxInt64 || member.Weight != 4 || !member.Draining {
		t.Fatalf("overflowed placement counters %+v", member)
	}
	applyStorageCapacity(&member, cluster.NodeRegistration{CapacityBytes: 20, UsedBytes: 21})
	if member.FreeBytes != 0 || member.Capacity != 20 {
		t.Fatal("invalid usage became allocatable space")
	}
}
