package server

import (
	"bytes"
	"context"
	"encoding/json"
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

func TestMetaRaftWALCompactionConfigDefaultsOff(t *testing.T) {
	serviceConfigHome(t)
	directory := t.TempDir()
	empty := filepath.Join(directory, "empty.toml")
	serviceConfigWrite(t, empty, "")

	command := &Command{}
	if err := command.Init("meta", "-c", empty, "--cluster-config", "unused.json"); err != nil {
		t.Fatal(err)
	}
	if command.allowRaftWALCompaction {
		t.Fatal("Raft WAL compaction was enabled by default")
	}

	toml := filepath.Join(directory, "enabled.toml")
	serviceConfigWrite(t, toml, "[meta.raft]\nallow_wal_compaction=true\n")
	command = &Command{}
	if err := command.Init("meta", "-c", toml, "--cluster-config", "unused.json"); err != nil {
		t.Fatal(err)
	}
	if !command.allowRaftWALCompaction {
		t.Fatal("TOML did not enable Raft WAL compaction")
	}

	command = &Command{}
	if err := command.Init("meta", "-c", toml, "--cluster-config", "unused.json", "--allow-raft-wal-compaction=false"); err != nil {
		t.Fatal(err)
	}
	if command.allowRaftWALCompaction {
		t.Fatal("CLI did not override TOML to disable Raft WAL compaction")
	}
}

func TestRaftCompactWALCommandParserAndDispatch(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	directory := t.TempDir()
	empty := filepath.Join(directory, "empty.toml")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}

	command := &Command{gatewayOptions: conf.GatewayOptions{Gateway: "127.0.0.1:17431", Explicit: true, FromCLI: true}}
	if err := command.Init("raft", "compact-wal", "-c", empty, "--cluster-config", "admin.json"); err != nil {
		t.Fatal(err)
	}
	if command.raft == nil || command.raft.config != "admin.json" || command.raft.server != "http://127.0.0.1:17431" || command.raft.timeout != 2*time.Minute {
		t.Fatalf("raft dispatch/priority: %+v", command.raft)
	}

	config := filepath.Join(directory, "raft.toml")
	serviceConfigWrite(t, config, "[raft]\ncredentials = 'admin.json'\nserver = 'http://127.0.0.1:1'\ntimeout = '9s'\n")
	command = &Command{}
	if err := command.Init("raft", "compact-wal", "-c", config, "--server", "http://127.0.0.1:2"); err != nil {
		t.Fatal(err)
	}
	if command.raft.config != "admin.json" || command.raft.server != "http://127.0.0.1:2" || command.raft.timeout != 9*time.Second {
		t.Fatalf("raft TOML/CLI priority: %+v", command.raft)
	}

	base := []string{"-c", empty, "--cluster-config", "admin.json"}
	for _, test := range []struct {
		name string
		args []string
	}{
		{name: "missing action"},
		{name: "unknown action", args: []string{"install"}},
		{name: "missing cluster config", args: []string{"compact-wal", "-c", empty}},
		{name: "zero timeout", args: append([]string{"compact-wal", "--timeout", "0s"}, base...)},
		{name: "positional argument", args: append([]string{"compact-wal", "extra"}, base...)},
		{name: "invalid server", args: append([]string{"compact-wal", "--server", "://bad"}, base...)},
		{name: "caller boundary", args: append([]string{"compact-wal", "--index", "10"}, base...)},
	} {
		t.Run(test.name, func(t *testing.T) {
			command := &Command{}
			args := append([]string{"raft"}, test.args...)
			if err := command.Init(args...); err == nil {
				t.Fatalf("accepted invalid raft command: %q", args)
			}
		})
	}
}

func TestRaftCompactWALCommandAuthenticatedRPC(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	type call struct {
		method string
		raw    json.RawMessage
	}
	expected := authority.RaftWALCompaction{
		LeaderTerm: 7, SnapshotGeneration: 3, CompactedThrough: 19, CompactedTerm: 5,
		DurableCommit: 23, RaftApplied: 23, RaftLast: 25, RetainedFirst: 20,
	}
	var (
		mu    sync.Mutex
		calls []call
	)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "raft-compact-cli", NodeID: "meta",
		Keys: map[string]cluster.Identity{
			"admin":  {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
			"client": {Principal: "writer", SecretAccessKey: secret, Roles: []string{"client"}},
		},
		Handler: func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			mu.Lock()
			calls = append(calls, call{method: method, raw: append(json.RawMessage(nil), raw...)})
			mu.Unlock()
			if method != authority.MethodRaftWALCompaction {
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
			Version: 1, Role: role, ClusterID: "raft-compact-cli", Incarnation: "epoch1",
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
		if err := command.Init(append([]string{"raft"}, args...)...); err != nil {
			return "", err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var output bytes.Buffer
		err := command.raft.run(ctx, &output)
		return output.String(), err
	}

	output, err := run("compact-wal", "-c", empty, "--cluster-config", adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	var decoded authority.RaftWALCompaction
	if err := json.Unmarshal([]byte(output), &decoded); err != nil {
		t.Fatalf("output=%q error=%v", output, err)
	}
	if decoded != expected {
		t.Fatalf("output=%+v want=%+v", decoded, expected)
	}
	mu.Lock()
	recorded := append([]call(nil), calls...)
	mu.Unlock()
	if len(recorded) != 1 || recorded[0].method != authority.MethodRaftWALCompaction || string(recorded[0].raw) != "{}" {
		t.Fatalf("compact-wal wire calls=%+v", recorded)
	}

	output, err = run("compact-wal", "-c", empty, "--cluster-config", clientConfig)
	if err == nil || output != "" || !strings.Contains(err.Error(), "admin credentials") {
		t.Fatalf("client identity output=%q error=%v", output, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != len(recorded) {
		t.Fatalf("non-admin identity reached authenticated RPC: calls=%d want=%d", len(calls), len(recorded))
	}
}

func TestRaftCompactWALCommandRejectsInvalidServerDescription(t *testing.T) {
	valid := authority.RaftWALCompaction{
		LeaderTerm: 1, SnapshotGeneration: 2, CompactedThrough: 3, CompactedTerm: 1,
		DurableCommit: 4, RaftApplied: 4, RaftLast: 5, RetainedFirst: 4,
	}
	for _, test := range []struct {
		name   string
		mutate func(*authority.RaftWALCompaction)
	}{
		{name: "zero leader term", mutate: func(r *authority.RaftWALCompaction) { r.LeaderTerm = 0 }},
		{name: "zero generation", mutate: func(r *authority.RaftWALCompaction) { r.SnapshotGeneration = 0 }},
		{name: "zero compacted index", mutate: func(r *authority.RaftWALCompaction) { r.CompactedThrough = 0 }},
		{name: "expanded retained boundary", mutate: func(r *authority.RaftWALCompaction) { r.RetainedFirst++ }},
		{name: "compacted beyond commit", mutate: func(r *authority.RaftWALCompaction) { r.DurableCommit = r.CompactedThrough - 1 }},
		{name: "compacted beyond applied", mutate: func(r *authority.RaftWALCompaction) { r.RaftApplied = r.CompactedThrough - 1 }},
		{name: "applied beyond last", mutate: func(r *authority.RaftWALCompaction) { r.RaftApplied = r.RaftLast + 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := valid
			test.mutate(&result)
			if err := validateRaftWALCompactionResult(result); err == nil {
				t.Fatalf("invalid compaction result accepted: %+v", result)
			}
		})
	}
	if err := validateRaftWALCompactionResult(valid); err != nil {
		t.Fatal(err)
	}
}
