package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func initializedCluster(t *testing.T) string {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "roles")
	c := &Command{}
	if err := c.Init("init", "--directory", directory, "--data-nodes", "3", "--meta-server", "http://127.0.0.1:7410"); err != nil {
		t.Fatal(err)
	}
	if err := c.Run(); err != nil {
		t.Fatal(err)
	}
	return directory
}

func TestMigrationAuthorityFirstStartCommandParsesOfflineBoundary(t *testing.T) {
	root := t.TempDir()
	args := []string{
		"migration-authority-first-start", "prepare",
		"--source", filepath.Join(root, "source"),
		"--target-manifest", filepath.Join(root, "target.json"),
		"--receipt", filepath.Join(root, "receipt.json"),
		"--source-capture", filepath.Join(root, "source-capture.json"),
		"--seed-inventory", filepath.Join(root, "seed.json"),
		"--restore-bundle", filepath.Join(root, "bundle.json"),
		"--authority-dirs", filepath.Join(root, "authority-map.json"),
		"--state-dirs", filepath.Join(root, "state-map.json"),
		"--authority-quarantines", filepath.Join(root, "authority-quarantine-map.json"),
		"--seed-quarantine", filepath.Join(root, "seed-quarantine"),
		"--plan", filepath.Join(root, "plan.json"),
		"--checkpoint", filepath.Join(root, "checkpoint.json"),
		"--materialization-checkpoint", filepath.Join(root, "materialization-checkpoint.json"),
	}
	command := &Command{}
	if err := command.Init(args...); err != nil {
		t.Fatal(err)
	}
	if command.migrationAuthorityFirstStart == nil || command.migrationAuthorityFirstStart.action != "prepare" {
		t.Fatalf("first-start command was not selected: %#v", command.migrationAuthorityFirstStart)
	}
	if command.migrationAuthorityFirstStart.sourceCapture != filepath.Join(root, "source-capture.json") {
		t.Fatalf("source capture path=%q", command.migrationAuthorityFirstStart.sourceCapture)
	}
	if command.migrationAuthorityFirstStart.materialization != filepath.Join(root, "materialization-checkpoint.json") {
		t.Fatalf("materialization checkpoint path=%q", command.migrationAuthorityFirstStart.materialization)
	}
	rollbackArgs := append([]string(nil), args...)
	rollbackArgs[1] = "rollback"
	if err := (&Command{}).Init(rollbackArgs...); err == nil || !strings.Contains(err.Error(), "materialization-checkpoint") {
		t.Fatalf("rollback accepted materialization checkpoint: %v", err)
	}
	if err := (&Command{}).Init("migration-authority-first-start", "invalid"); err == nil {
		t.Fatal("invalid first-start action was accepted")
	}
}

func TestMetaAuthorityGroupCommitFlags(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	config := filepath.Join(t.TempDir(), "meta.toml")
	if err := os.WriteFile(config, []byte("[meta]\ncredentials='/unused/meta.json'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("meta", "-c", config,
		"--authority-group-commit-window", "25ms",
		"--authority-group-commit-callers", "8",
		"--authority-deferred-native-wal",
		"--publish-close-coalesce-window", "3ms",
		"--raw-first", "--raw-first-workers", "3", "--local-export"); err != nil {
		t.Fatal(err)
	}
	if command.authorityGroupCommitWindow != 25*time.Millisecond || command.authorityGroupCommitCallers != 8 {
		t.Fatalf("group commit flags window=%s callers=%d", command.authorityGroupCommitWindow, command.authorityGroupCommitCallers)
	}
	if !command.authorityDeferredNativeWAL {
		t.Fatal("deferred native/WAL flag was not parsed")
	}
	if command.publishCloseCoalesceWindow != 3*time.Millisecond {
		t.Fatalf("publish-close coalesce window=%s", command.publishCloseCoalesceWindow)
	}
	if command.publishCloseCoalesceAuto {
		t.Fatal("publish-close coalesce auto flag was set without its option")
	}
	if !command.rawFirst || command.rawFirstWorkers != 3 {
		t.Fatalf("raw-first flags enabled=%t workers=%d", command.rawFirst, command.rawFirstWorkers)
	}
	if !command.localExport {
		t.Fatal("local-export flag was not parsed")
	}
	auto := &Command{}
	if err := auto.Init("meta", "-c", config, "--publish-close-coalesce-auto"); err != nil {
		t.Fatal(err)
	}
	if !auto.publishCloseCoalesceAuto || auto.publishCloseCoalesceWindow != 0 {
		t.Fatalf("publish-close auto flag mode=%t window=%s", auto.publishCloseCoalesceAuto, auto.publishCloseCoalesceWindow)
	}
	defaultRaw := &Command{}
	if err := defaultRaw.Init("meta", "-c", config); err != nil {
		t.Fatal(err)
	}
	if defaultRaw.rawFirst || defaultRaw.rawFirstWorkers != 2 {
		t.Fatalf("raw-first defaults enabled=%t workers=%d", defaultRaw.rawFirst, defaultRaw.rawFirstWorkers)
	}
	if defaultRaw.localExport {
		t.Fatal("local-export default was enabled")
	}
	invalidRaw := &Command{}
	if err := invalidRaw.Init("meta", "-c", config, "--raw-first-workers", "33"); err == nil {
		t.Fatal("raw-first-workers upper bound was not enforced")
	}
}

func TestClusterInitScopedIdentitiesAndNoOverwrite(t *testing.T) {
	dir := initializedCluster(t)
	meta, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(meta.NodeKeys) != 5 || len(meta.Identities) != 10 {
		t.Fatalf("metadata authority: %d keys %d identities", len(meta.NodeKeys), len(meta.Identities))
	}
	for _, name := range []string{"meta", "auth", "client", "reader", "data-1", "data-2", "data-3"} {
		p := filepath.Join(dir, name+".json")
		info, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0600 {
			t.Fatalf("%s mode %o", name, info.Mode().Perm())
		}
		cfg, err := cluster.LoadConfig(p)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Role == "auth" {
			if cfg.NodeID != "auth" || len(cfg.Identities) != len(meta.Identities) || len(cfg.NodeKeys) != len(meta.NodeKeys) {
				t.Fatal("standalone Auth lacks the independent authority configuration")
			}
		} else if cfg.Role != "meta" {
			if len(cfg.Identities) != 0 || len(cfg.NodeKeys) != 0 {
				t.Fatalf("%s leaked authority secrets", name)
			}
			id := meta.Identities[cfg.AccessKeyID]
			if id.SecretAccessKey != cfg.SecretAccessKey {
				t.Fatal("issued identity mismatch")
			}
			if cfg.Role == "data" && *cfg.OwnKeys != meta.NodeKeys[cfg.NodeID] {
				t.Fatal("node key mismatch")
			}
		}
	}
	before, _ := os.ReadFile(filepath.Join(dir, "client.json"))
	c := &Command{}
	if err := c.Init("init", "--directory", dir); err != nil {
		t.Fatal(err)
	}
	if err := c.Run(); err == nil {
		t.Fatal("config overwrite accepted")
	}
	after, _ := os.ReadFile(filepath.Join(dir, "client.json"))
	if !bytes.Equal(before, after) {
		t.Fatal("existing credentials changed")
	}
}

func TestClusterDataAuthRealHTTPIntegrityAndReceipts(t *testing.T) {
	dir := initializedCluster(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	authority, err := cfg.Authority()
	if err != nil {
		t.Fatal(err)
	}
	nodeKeys := cfg.NodeKeys["data-1"]
	data, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: "data-1", StorageIncarnation: "disk-1", Backend: backend.NewMemory(), StagingDir: t.TempDir(), Authorize: func(r *http.Request, op clusterdata.Operation, transfer clusterdata.Transfer) error {
		return verifyDataRequest(authority, r, op, transfer)
	}, SignReceipt: func(r clusterdata.Receipt) (string, error) {
		return cluster.SignReceipt(nodeKeys.ReceiptKey, clusterdata.ReceiptBytes(r)), nil
	}, SignResponse: signDataResponse(authority)})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(data)
	defer httpServer.Close()
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{Authorize: authorizeDataClient(authority), VerifyResponse: verifyDataResponse(authority), VerifyReceipt: func(r clusterdata.Receipt) error {
		return cluster.VerifyReceipt(nodeKeys.ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	body := bytes.Repeat([]byte("small real HTTP transfer"), 32768)
	descriptor, err := clusterdata.NewDescriptor(chunk.Hash(body), int64(len(body)), "raw", body)
	if err != nil {
		t.Fatal(err)
	}
	transfer := clusterdata.Transfer{Descriptor: descriptor, NodeID: "data-1", StorageIncarnation: "disk-1", UploadID: "upload-1", AttemptID: "attempt-1"}
	node := clusterdata.Node{NodeID: "data-1", Endpoints: []string{httpServer.URL}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	receipt, err := client.Put(ctx, node, transfer, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Signature == "" {
		t.Fatal("unsigned receipt")
	}
	got, err := client.Get(ctx, node, transfer)
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("verified read bytes=%d err=%v", len(got), err)
	}
	request, _ := http.NewRequest(http.MethodGet, httpServer.URL+"/v1/data/"+descriptor.ObjectID, nil)
	if err := clusterdata.SetTransfer(request, transfer); err != nil {
		t.Fatal(err)
	}
	if err := authorizeDataClient(authority)(request, clusterdata.Read, transfer); err != nil {
		t.Fatal(err)
	}
	transfer.AttemptID = "changed"
	if err := clusterdata.SetTransfer(request, transfer); err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("changed attempt status=%d", response.StatusCode)
	}
}

func TestClusterGatewayStreamsAndOwnsWebSockets(t *testing.T) {
	secret := strings.Repeat("s", 32)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "cluster", NodeID: "meta", Keys: map[string]cluster.Identity{"client": {Principal: "alice", SecretAccessKey: secret}}, Handler: func(_ context.Context, _ cluster.Principal, _ string, payload json.RawMessage) (any, error) {
		var value string
		err := json.Unmarshal(payload, &value)
		return value, err
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close(context.Background())
	streamStarted := make(chan struct{})
	streamContinue := make(chan struct{})
	mux := http.NewServeMux()
	mux.Handle("/v1/control", rpc)
	mux.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "first")
		w.(http.Flusher).Flush()
		close(streamStarted)
		select {
		case <-streamContinue:
			_, _ = io.WriteString(w, "last")
		case <-r.Context().Done():
		}
	})
	upstream := httptest.NewServer(mux)
	defer upstream.Close()
	proxy, transport, err := clusterGateway(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.CloseIdleConnections()
	rawListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := clusterruntime.OwnListener(rawListener)
	server := &http.Server{Handler: proxy}
	go server.Serve(listener)
	defer server.Close()
	defer listener.Close()
	base := "http://" + listener.Addr().String()
	client, err := cluster.DialRPC(context.Background(), base+"/v1/control", cluster.RPCClientConfig{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "client", SecretAccessKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var value string
	if err := client.Call(context.Background(), "echo", "hello", &value); err != nil || value != "hello" {
		t.Fatalf("gateway RPC %q %v", value, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/stream", nil)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	prefix := make([]byte, 5)
	if _, err := io.ReadFull(response.Body, prefix); err != nil || string(prefix) != "first" {
		t.Fatalf("stream first %q %v", prefix, err)
	}
	<-streamStarted
	close(streamContinue)
	suffix, err := io.ReadAll(response.Body)
	if err != nil || string(suffix) != "last" {
		t.Fatalf("stream last %q %v", suffix, err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-client.Done():
	case <-time.After(time.Second):
		t.Fatal("gateway leaked hijacked WebSocket")
	}
}

func TestClusterMetaBootstrapNotReadyAndCancelsConnections(t *testing.T) {
	dir := initializedCluster(t)
	metaConfig, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	nodeConfig, err := cluster.LoadConfig(filepath.Join(dir, "data-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	state := t.TempDir()
	toml := filepath.Join(state, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	metadata := filepath.Join(state, "meta", "metadata.db")
	index := filepath.Join(state, "meta", "objects.db")
	command := &Command{}
	if err := command.Init("meta", "-c", toml, "--cluster-config", filepath.Join(dir, "meta.json"), "--listen", address, "--metadata", metadata, "--cluster-index", index, "--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- command.runMeta(ctx, metaConfig) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		response, err := http.Get("http://" + address + "/healthz")
		if err == nil {
			status := response.StatusCode
			_ = response.Body.Close()
			if status != http.StatusServiceUnavailable {
				t.Fatalf("bootstrap health=%d", status)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("metadata bootstrap listener unavailable")
		}
		time.Sleep(time.Millisecond)
	}
	node, err := cluster.DialRPC(context.Background(), "http://"+address+"/v1/control", nodeConfig.RPCConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	registration := cluster.NodeRegistration{NodeID: nodeConfig.NodeID, StorageIncarnation: "disk", Endpoints: []string{"http://127.0.0.1:7411"}}
	if err := node.Call(context.Background(), "node.register", registration, nil); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{metadata, index} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("bootstrap touched persistent state %s: %v", path, err)
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("metadata bootstrap did not stop")
	}
	select {
	case <-node.Done():
	case <-time.After(time.Second):
		t.Fatal("metadata bootstrap leaked node connection")
	}
}
