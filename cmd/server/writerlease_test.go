package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
)

func TestWriterLeaseCommandParserAndDispatch(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	directory := t.TempDir()
	empty := filepath.Join(directory, "empty.toml")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}
	command := &Command{gatewayOptions: conf.GatewayOptions{Gateway: "127.0.0.1:17420", Explicit: true, FromCLI: true}}
	if err := command.Init("writerlease", "list", "-c", empty, "--cluster-config", "admin.json", "--limit", "7"); err != nil {
		t.Fatal(err)
	}
	if command.writerlease == nil || command.writerlease.action != "list" || command.writerlease.limit != 7 || command.writerlease.server != "http://127.0.0.1:17420" {
		t.Fatalf("writerlease dispatch/priority: %+v", command.writerlease)
	}

	config := filepath.Join(directory, "writerlease.toml")
	if err := os.WriteFile(config, []byte("[writerlease]\ncredentials = 'admin.json'\nserver = 'http://127.0.0.1:1'\ntimeout = '9s'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command = &Command{}
	if err := command.Init("writerlease", "fence", "-c", config, "--expected-fence", "4", "--reason", "operator fence", "--server", "http://127.0.0.1:2"); err != nil {
		t.Fatal(err)
	}
	if command.writerlease.expectedFence != 4 || command.writerlease.timeout != 9*time.Second || command.writerlease.server != "http://127.0.0.1:2" {
		t.Fatalf("TOML/CLI priority: %+v", command.writerlease)
	}

	base := []string{"-c", empty, "--cluster-config", "admin.json"}
	for _, test := range []struct {
		name string
		args []string
	}{
		{"missing action", nil},
		{"unknown action", []string{"other"}},
		{"zero list limit", append([]string{"list", "--limit", "0"}, base...)},
		{"oversize list limit", append([]string{"list", "--limit", "4097"}, base...)},
		{"exact id only", append([]string{"revoke", "--id", "lease", "--reason", "test"}, base...)},
		{"exact mixed selector", append([]string{"revoke", "--id", "lease", "--epoch", "2", "--fence", "1", "--writer-id", "writer", "--reason", "test"}, base...)},
		{"empty selector", append([]string{"revoke", "--reason", "test"}, base...)},
		{"half range", append([]string{"revoke", "--namespace-id", "ns", "--range-start", "0", "--reason", "test"}, base...)},
		{"empty range", append([]string{"revoke", "--namespace-id", "ns", "--range-start", "0", "--range-end", "0", "--reason", "test"}, base...)},
		{"file without namespace", append([]string{"revoke", "--file-id", "7", "--reason", "test"}, base...)},
		{"revoke without reason", append([]string{"revoke", "--namespace-id", "ns"}, base...)},
		{"zero expected fence", append([]string{"fence", "--reason", "test"}, base...)},
		{"fence without reason", append([]string{"fence", "--expected-fence", "1"}, base...)},
		{"positional argument", append([]string{"list", "extra"}, base...)},
	} {
		t.Run(test.name, func(t *testing.T) {
			command := &Command{}
			args := append([]string{"writerlease"}, test.args...)
			if err := command.Init(args...); err == nil {
				t.Fatalf("accepted invalid writerlease command: %q", args)
			}
		})
	}
}

func TestWriterLeaseCommandAuthenticatedRPC(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	type call struct {
		method string
		raw    json.RawMessage
	}
	var (
		mu    sync.Mutex
		calls []call
	)
	handler := func(_ context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		mu.Lock()
		calls = append(calls, call{method: method, raw: append(json.RawMessage(nil), raw...)})
		mu.Unlock()
		switch method {
		case writerlease.MethodList:
			return writerlease.ListResult{Epoch: 8, Fence: 2, Leases: []writerlease.Record{{ID: "lease-list", Epoch: 8, Fence: 2}}}, nil
		case writerlease.MethodRevoke:
			return writerlease.RevokeResult{Revoked: 1, Epoch: 9, Fence: 2}, nil
		case writerlease.MethodFence:
			return writerlease.FenceResult{Fence: 3, Epoch: 10}, nil
		default:
			return nil, cluster.Error(cluster.CodeNotFound, "unknown method")
		}
	}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "writerlease-cli", NodeID: "meta",
		Keys: map[string]cluster.Identity{
			"admin":  {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
			"client": {Principal: "writer", SecretAccessKey: secret, Roles: []string{"client"}},
		},
		Handler: handler, PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(rpc)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := rpc.Close(ctx); err != nil {
			t.Error(err)
		}
		httpServer.Close()
	})
	directory := t.TempDir()
	empty := filepath.Join(directory, "empty.toml")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}
	writeConfig := func(name, role, key string) string {
		t.Helper()
		identity := cluster.Config{Version: 1, Role: role, ClusterID: "writerlease-cli", Incarnation: "epoch1", MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: key, SecretAccessKey: secret}
		raw, err := json.Marshal(identity)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(directory, name+".json")
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	adminConfig := writeConfig("admin", "admin", "admin")
	clientConfig := writeConfig("client", "client", "client")

	run := func(args ...string) (string, error) {
		t.Helper()
		command := &Command{}
		if err := command.Init(append([]string{"writerlease"}, args...)...); err != nil {
			return "", err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var output bytes.Buffer
		err := command.writerlease.run(ctx, &output)
		return output.String(), err
	}

	output, err := run("list", "-c", empty, "--cluster-config", adminConfig, "--limit", "3", "--writer-id", "writer")
	if err != nil || !strings.Contains(output, `"id":"lease-list"`) {
		t.Fatalf("list output=%q error=%v", output, err)
	}
	output, err = run("revoke", "-c", empty, "--cluster-config", adminConfig, "--id", "lease-1", "--epoch", "7", "--fence", "2", "--reason", "operator revoke")
	if err != nil || !strings.Contains(output, `"revoked":1`) {
		t.Fatalf("exact revoke output=%q error=%v", output, err)
	}
	output, err = run("revoke", "-c", empty, "--cluster-config", adminConfig, "--namespace-id", "ns", "--file-id", "7", "--range-start", "1048576", "--range-end", "2097152", "--reason", "operator range revoke")
	if err != nil || !strings.Contains(output, `"fence":2`) {
		t.Fatalf("selector revoke output=%q error=%v", output, err)
	}
	output, err = run("fence", "-c", empty, "--cluster-config", adminConfig, "--expected-fence", "2", "--reason", "operator fence")
	if err != nil || !strings.Contains(output, `"fence":3`) {
		t.Fatalf("fence output=%q error=%v", output, err)
	}

	mu.Lock()
	recorded := append([]call(nil), calls...)
	mu.Unlock()
	if len(recorded) != 4 {
		t.Fatalf("RPC calls=%d", len(recorded))
	}
	var listRequest writerlease.ListRequest
	if err := json.Unmarshal(recorded[0].raw, &listRequest); err != nil || recorded[0].method != writerlease.MethodList || listRequest.Limit != 3 || listRequest.Selector.WriterID != "writer" {
		t.Fatalf("list wire: method=%s raw=%s error=%v", recorded[0].method, recorded[0].raw, err)
	}
	var exact writerlease.RevokeRequest
	if err := json.Unmarshal(recorded[1].raw, &exact); err != nil || exact.ID != "lease-1" || exact.Epoch != 7 || exact.Fence != 2 || exact.Reason != "operator revoke" {
		t.Fatalf("exact revoke wire: raw=%s error=%v", recorded[1].raw, err)
	}
	var selector writerlease.RevokeRequest
	if err := json.Unmarshal(recorded[2].raw, &selector); err != nil || selector.ID != "" || selector.Selector.FileID != 7 || selector.Selector.Range == nil || selector.Selector.Range.Start != 1<<20 || selector.Selector.Range.End != 2<<20 {
		t.Fatalf("selector wire: raw=%s error=%v", recorded[2].raw, err)
	}
	var fence writerlease.FenceRequest
	if err := json.Unmarshal(recorded[3].raw, &fence); err != nil || fence.ExpectedFence != 2 || fence.Reason != "operator fence" {
		t.Fatalf("fence wire: raw=%s error=%v", recorded[3].raw, err)
	}

	output, err = run("list", "-c", empty, "--cluster-config", clientConfig)
	if err == nil || output != "" || !strings.Contains(err.Error(), "admin credentials") {
		t.Fatalf("client identity list output=%q error=%v", output, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != len(recorded) {
		t.Fatalf("non-admin identity reached authenticated RPC: calls=%d want=%d", len(calls), len(recorded))
	}
}

func TestWriterLeaseCommandRejectsWrongFenceAtServer(t *testing.T) {
	// The CLI forwards the observed triple unchanged. The Authority remains the
	// final check; this guards against a client silently replacing a stale fence.
	const secret = "0123456789abcdef0123456789abcdef"
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "writerlease-cli-stale", NodeID: "meta",
		Keys: map[string]cluster.Identity{
			"admin": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
		},
		Handler: func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
			return nil, cluster.Error(cluster.CodeConflict, "writer lease is stale")
		}, PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(rpc)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = rpc.Close(ctx)
		httpServer.Close()
	})
	directory := t.TempDir()
	empty := filepath.Join(directory, "empty.toml")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}
	identity := cluster.Config{Version: 1, Role: "admin", ClusterID: "writerlease-cli-stale", Incarnation: "epoch1", MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: "admin", SecretAccessKey: secret}
	raw, _ := json.Marshal(identity)
	config := filepath.Join(directory, "admin.json")
	if err := os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("writerlease", "revoke", "-c", empty, "--cluster-config", config, "--id", "lease", "--epoch", "3", "--fence", "1", "--reason", "stale test"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = command.writerlease.run(ctx, &bytes.Buffer{})
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("stale exact revoke error=%v", err)
	}
}
