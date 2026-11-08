package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestRegistryIdentityBindingLeaseAndCopy(t *testing.T) {
	registry, err := NewRegistry(100 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	registration := NodeRegistration{NodeID: "data-a", StorageIncarnation: "disk-1", Endpoints: []string{"http://127.0.0.1:7411"}, PublicEndpoints: []string{"https://data.example/base"}, Capabilities: []string{"storage", "compress:gzip:fpga"}}
	raw, _ := json.Marshal(registration)
	for _, principal := range []Principal{{ID: "data-a", Roles: []string{"client"}}, {ID: "data-b", Roles: []string{"node"}}} {
		if _, err := registry.Handle(context.Background(), principal, "node.register", raw); err == nil {
			t.Fatal("unbound registration accepted")
		}
	}
	_, _, client := rpcFixture(t, registry.Handle, func(cfg *RPCServerConfig) {
		cfg.Keys = map[string]Identity{"client": {Principal: "data-a", SecretAccessKey: testSecret, Roles: []string{"node"}}}
	})
	var reply NodeRegistration
	if err := client.Call(context.Background(), "node.register", registration, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Expires.IsZero() {
		t.Fatal("lease expiry missing")
	}
	nodes := registry.Nodes()
	if len(nodes) != 1 {
		t.Fatal(nodes)
	}
	nodes[0].Endpoints[0] = "http://changed"
	actual, ok := registry.Lookup("data-a")
	if !ok || actual.Endpoints[0] != registration.Endpoints[0] {
		t.Fatal("snapshot mutation changed registry")
	}
	time.Sleep(time.Until(reply.Expires) + time.Millisecond)
	if len(registry.Nodes()) != 0 {
		t.Fatal("expired lease retained for placement")
	}
	if _, ok := registry.Lookup("data-a"); ok {
		t.Fatal("expired lease resolved")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := registry.WaitNodes(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestRegistryWaitNodesWakesOnRegistration(t *testing.T) {
	r, _ := NewRegistry(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.WaitNodes(ctx, 1) }()
	n := NodeRegistration{NodeID: "node", StorageIncarnation: "disk", Endpoints: []string{"http://127.0.0.1:1"}}
	b, _ := json.Marshal(n)
	if _, err := r.Handle(ctx, Principal{ID: "node", Roles: []string{"node"}}, "node.register", b); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
