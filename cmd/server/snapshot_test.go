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
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestSnapshotCommandParserAndDispatch(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	directory := t.TempDir()
	empty := filepath.Join(directory, "empty.toml")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}

	command := &Command{gatewayOptions: conf.GatewayOptions{Gateway: "127.0.0.1:17430", Explicit: true, FromCLI: true}}
	if err := command.Init("snapshot", "create", "-c", empty, "--cluster-config", "admin.json"); err != nil {
		t.Fatal(err)
	}
	if command.snapshot == nil || command.snapshot.config != "admin.json" || command.snapshot.server != "http://127.0.0.1:17430" || command.snapshot.timeout != 2*time.Minute {
		t.Fatalf("snapshot dispatch/priority: %+v", command.snapshot)
	}

	config := filepath.Join(directory, "snapshot.toml")
	if err := os.WriteFile(config, []byte("[snapshot]\ncredentials = 'admin.json'\nserver = 'http://127.0.0.1:1'\ntimeout = '9s'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	command = &Command{}
	if err := command.Init("snapshot", "create", "-c", config, "--server", "http://127.0.0.1:2"); err != nil {
		t.Fatal(err)
	}
	if command.snapshot.config != "admin.json" || command.snapshot.server != "http://127.0.0.1:2" || command.snapshot.timeout != 9*time.Second {
		t.Fatalf("snapshot TOML/CLI priority: %+v", command.snapshot)
	}

	base := []string{"-c", empty, "--cluster-config", "admin.json"}
	for _, test := range []struct {
		name string
		args []string
	}{
		{name: "missing action"},
		{name: "unknown action", args: []string{"install"}},
		{name: "missing cluster config", args: []string{"create", "-c", empty}},
		{name: "zero timeout", args: append([]string{"create", "--timeout", "0s"}, base...)},
		{name: "positional argument", args: append([]string{"create", "extra"}, base...)},
		{name: "invalid server", args: append([]string{"create", "--server", "://bad"}, base...)},
	} {
		t.Run(test.name, func(t *testing.T) {
			command := &Command{}
			args := append([]string{"snapshot"}, test.args...)
			if err := command.Init(args...); err == nil {
				t.Fatalf("accepted invalid snapshot command: %q", args)
			}
		})
	}
}

func TestSnapshotCommandAuthenticatedRPC(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	type call struct {
		method string
		raw    json.RawMessage
	}
	expected := authority.SnapshotCreateResult{
		Generation: 4, LastIncludedIndex: 19, LastIncludedTerm: 3,
		Commit: 21, Applied: 19, Bytes: 4096,
		SHA256: strings.Repeat("a", 64),
	}
	var (
		mu    sync.Mutex
		calls []call
	)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "snapshot-cli", NodeID: "meta",
		Keys: map[string]cluster.Identity{
			"admin":  {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
			"client": {Principal: "writer", SecretAccessKey: secret, Roles: []string{"client"}},
		},
		Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			mu.Lock()
			calls = append(calls, call{method: method, raw: append(json.RawMessage(nil), raw...)})
			mu.Unlock()
			if method != authority.MethodSnapshotCreate {
				return nil, cluster.Error(cluster.CodeNotFound, "unknown method")
			}
			return expected, nil
		},
		PingInterval: time.Hour,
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
		identity := cluster.Config{
			Version: 1, Role: role, ClusterID: "snapshot-cli", Incarnation: "epoch1",
			MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: key, SecretAccessKey: secret,
		}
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
		if err := command.Init(append([]string{"snapshot"}, args...)...); err != nil {
			return "", err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var output bytes.Buffer
		err := command.snapshot.run(ctx, &output)
		return output.String(), err
	}

	output, err := run("create", "-c", empty, "--cluster-config", adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	var decoded authority.SnapshotCreateResult
	if err := json.Unmarshal([]byte(output), &decoded); err != nil {
		t.Fatalf("output=%q error=%v", output, err)
	}
	if decoded != expected {
		t.Fatalf("output=%+v want=%+v", decoded, expected)
	}
	mu.Lock()
	recorded := append([]call(nil), calls...)
	mu.Unlock()
	if len(recorded) != 1 || recorded[0].method != authority.MethodSnapshotCreate || string(recorded[0].raw) != "{}" {
		t.Fatalf("create wire calls=%+v", recorded)
	}

	output, err = run("create", "-c", empty, "--cluster-config", clientConfig)
	if err == nil || output != "" || !strings.Contains(err.Error(), "admin credentials") {
		t.Fatalf("client identity output=%q error=%v", output, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != len(recorded) {
		t.Fatalf("non-admin identity reached authenticated RPC: calls=%d want=%d", len(calls), len(recorded))
	}
}

func TestSnapshotCommandRejectsInvalidServerDescription(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	valid := authority.SnapshotCreateResult{
		Generation: 1, LastIncludedIndex: 2, LastIncludedTerm: 1,
		Commit: 2, Applied: 2, Bytes: 128, SHA256: strings.Repeat("b", 64),
	}
	for _, test := range []struct {
		name   string
		mutate func(*authority.SnapshotCreateResult)
	}{
		{name: "zero generation", mutate: func(r *authority.SnapshotCreateResult) { r.Generation = 0 }},
		{name: "zero index", mutate: func(r *authority.SnapshotCreateResult) { r.LastIncludedIndex = 0 }},
		{name: "zero term", mutate: func(r *authority.SnapshotCreateResult) { r.LastIncludedTerm = 0 }},
		{name: "commit before index", mutate: func(r *authority.SnapshotCreateResult) { r.Commit = r.LastIncludedIndex - 1 }},
		{name: "applied before index", mutate: func(r *authority.SnapshotCreateResult) { r.Applied = r.LastIncludedIndex - 1 }},
		{name: "empty payload", mutate: func(r *authority.SnapshotCreateResult) { r.Bytes = 0 }},
		{name: "short digest", mutate: func(r *authority.SnapshotCreateResult) { r.SHA256 = "abcd" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := valid
			test.mutate(&result)
			rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
				ClusterID: "snapshot-cli-invalid", NodeID: "meta",
				Keys: map[string]cluster.Identity{
					"admin": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
				},
				Handler: func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
					return result, nil
				},
				PingInterval: time.Hour,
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
			identity := cluster.Config{
				Version: 1, Role: "admin", ClusterID: "snapshot-cli-invalid", Incarnation: "epoch1",
				MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: "admin", SecretAccessKey: secret,
			}
			raw, _ := json.Marshal(identity)
			config := filepath.Join(directory, "admin.json")
			if err := os.WriteFile(config, raw, 0600); err != nil {
				t.Fatal(err)
			}
			command := &Command{}
			if err := command.Init("snapshot", "create", "-c", empty, "--cluster-config", config); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var output bytes.Buffer
			err = command.snapshot.run(ctx, &output)
			if err == nil || !strings.Contains(err.Error(), "invalid applied snapshot description") || output.Len() != 0 {
				t.Fatalf("invalid server description output=%q error=%v", output.String(), err)
			}
		})
	}
}

func TestSnapshotCommandPropagatesRPCTypedError(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "snapshot-cli-error", NodeID: "meta",
		Keys: map[string]cluster.Identity{
			"admin": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
		},
		Handler: func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
			return nil, cluster.Error(cluster.CodeUnavailable, "no current leader")
		},
		PingInterval: time.Hour,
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
	identity := cluster.Config{
		Version: 1, Role: "admin", ClusterID: "snapshot-cli-error", Incarnation: "epoch1",
		MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: "admin", SecretAccessKey: secret,
	}
	raw, _ := json.Marshal(identity)
	config := filepath.Join(directory, "admin.json")
	if err := os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("snapshot", "create", "-c", empty, "--cluster-config", config); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = command.snapshot.run(ctx, &bytes.Buffer{})
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("typed RPC error=%v", err)
	}
}
