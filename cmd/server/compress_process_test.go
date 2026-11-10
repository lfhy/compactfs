package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	compute "github.com/lfhy/compactfs/codec/cluster"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
)

// This opt-in regression uses an already built product binary, independent
// processes, and the same core.Access boundary shared by all three exports.
// Observing proxies supply evidence without adding unauthenticated debug APIs
// to production services. Every directory and child PID belongs to this test.
func TestComputeRealProcessesDiscoveryProxyAndFallback(t *testing.T) {
	binary := os.Getenv("CPFS_COMPUTE_BINARY")
	if binary == "" {
		t.Skip("set CPFS_COMPUTE_BINARY to an already built compactfs binary")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	image, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	work := os.Getenv("CPFS_COMPUTE_WORK_ROOT")
	if work == "" {
		work = t.TempDir()
	}
	root, err := os.MkdirTemp(work, "compactfs-compute-regression-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "owner"), []byte(t.Name()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("process regression artifacts: %s", root)
	report := map[string]any{
		"root": root, "binary": binary, "binary_xxh3_128": compute.Hash(image),
		"topology": "one host, loopback TCP, 1 Meta + 3 Data + 1 compute + 1 Gateway + 2 core.Access clients",
		"codec":    "gzip CPU compute node; same-wire CPU fallback", "chunk_bytes": 1 << 20,
		"sync_boundary":              "backend RF3 and local Meta/index fsync; single Meta",
		"not_a_throughput_benchmark": true,
	}
	defer func() {
		report["success"] = !t.Failed()
		b, marshalErr := json.MarshalIndent(report, "", "  ")
		if marshalErr != nil {
			t.Error(marshalErr)
			return
		}
		if err := os.WriteFile(filepath.Join(root, "report.json"), append(b, '\n'), 0o600); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var processes []*computeTestProcess
	var commands [][]string
	start := func(name string, args ...string) *computeTestProcess {
		t.Helper()
		commands = append(commands, append([]string{binary}, args...))
		p := startComputeTestProcess(t, root, name, binary, args)
		processes = append(processes, p)
		return p
	}
	defer func() {
		for i := len(processes) - 1; i >= 0; i-- {
			processes[i].stop(t)
		}
		report["commands"] = commands
	}()
	metaURL, gatewayURL, computeURL := computeTestURL(t), computeTestURL(t), computeTestURL(t)
	credentials := filepath.Join(root, "credentials")
	initArgs := []string{"server", "init", "--directory", credentials, "--meta-server", metaURL, "--data-nodes", "3", "--compute-nodes", "1"}
	commands = append(commands, append([]string{binary}, initArgs...))
	init := exec.CommandContext(ctx, binary, initArgs...)
	if output, err := init.CombinedOutput(); err != nil {
		t.Fatalf("init: %v: %s", err, output)
	}
	empty := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	meta := start("meta", "server", "meta", "-c", empty, "--cluster-config", filepath.Join(credentials, "meta.json"),
		"--listen", strings.TrimPrefix(metaURL, "http://"), "--metadata", filepath.Join(root, "metadata.db"),
		"--cluster-index", filepath.Join(root, "objects.db"), "--cache", "", "--writeback=false", "--metadata-backup=false",
		"--codec", "gzip", "--worker-mode", "local", "--chunk-size", "1MiB", "--read-cache-bytes", "0", "--read-ahead", "0",
		"--sync-mode", "backend", "--compute-force-remote", "--compute-timeout", "500ms")
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("data-%d", i)
		endpoint := computeTestURL(t)
		start(name, "server", "data", "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", strings.TrimPrefix(endpoint, "http://"), "--advertise", endpoint,
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms")
	}
	waitComputeProcessHealth(t, ctx, metaURL, meta)
	computeRecorder := newComputeTestRecorder(t, computeURL)
	defer computeRecorder.close()
	computeArgs := []string{"server", "compress", "--cluster-config", filepath.Join(credentials, "compute-1.json"),
		"--listen", strings.TrimPrefix(computeURL, "http://"), "--advertise", computeRecorder.server.URL,
		"--directory", filepath.Join(root, "compute"), "--heartbeat", "100ms", "--codec", "gzip", "--worker-mode", "local"}
	worker := start("compute", computeArgs...)
	waitComputeProcessHealth(t, ctx, computeURL, worker)
	gateway := start("gateway", "server", "gateway", "--listen", strings.TrimPrefix(gatewayURL, "http://"), "--upstream", metaURL)
	waitComputeProcessHealth(t, ctx, gatewayURL, gateway)
	gatewayRecorder := newComputeTestRecorder(t, gatewayURL)
	defer gatewayRecorder.close()
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	rpc, err := cluster.DialRPC(ctx, gatewayRecorder.server.URL+"/v1/control", identity.RPCConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close()
	var discovered clusterfs.ComputeMembers
	if err := rpc.Call(ctx, "compute.members", struct{}{}, &discovered); err != nil {
		t.Fatal(err)
	}
	if len(discovered.Members) != 1 || discovered.Members[0].NodeID != "compute-1" || discovered.Members[0].Endpoint != computeRecorder.server.URL || !discovered.Policy.ForceRemote {
		t.Fatalf("compute discovery: %+v", discovered)
	}
	report["discovered"] = discovered
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	fence := &computeTestGatewayFence{transport: transport, allowed: strings.TrimPrefix(gatewayRecorder.server.URL, "http://")}
	dial := func(server, route string, client *http.Client) *clusterfs.Client {
		t.Helper()
		c, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: server, DataRoute: route, ClusterID: identity.ClusterID,
			NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey, HTTPClient: client})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	direct := dial(metaURL, "direct", nil)
	defer direct.Close()
	proxy := dial(gatewayRecorder.server.URL, "proxy", &http.Client{Transport: fence, Timeout: 5 * time.Second})
	defer proxy.Close()
	payload := func(tag byte) []byte {
		raw := bytes.Repeat([]byte("verified distributed compression and RF3 publication\n"), (1<<20)/50+1)
		raw = raw[:1<<20]
		raw[0] = tag
		return raw
	}
	checks := []string{"leased compute discovery over authenticated WebSocket through Gateway"}
	for i, route := range []string{"direct", "proxy"} {
		client := direct
		if route == "proxy" {
			client = proxy
		}
		raw := payload(byte('A' + i))
		before := len(computeRecorder.snapshot())
		writeComputeTestFile(t, ctx, client, route+"-remote", raw)
		readComputeTestFile(t, ctx, proxy, route+"-remote", raw)
		events := computeRecorder.snapshot()[before:]
		if !hasComputeTestSuccess(events, compute.Hash(raw)) {
			t.Fatalf("%s write did not actually use authenticated compute: %+v", route, events)
		}
		checks = append(checks, route+" remote gzip encoding, RF3 backend sync and cross-client exact readback")
	}
	if events := gatewayRecorder.snapshot(); !hasComputeTestRoute(events, "/nodes/compute-1"+compute.EncodePath) {
		t.Fatalf("proxy client bypassed Gateway /nodes route: %+v", events)
	}
	worker.stop(t)
	before := len(computeRecorder.snapshot())
	fallbackRaw := payload('F')
	started := time.Now()
	writeComputeTestFile(t, ctx, proxy, "cpu-fallback", fallbackRaw)
	report["compute_absent_backend_sync_seconds"] = time.Since(started).Seconds()
	readComputeTestFile(t, ctx, direct, "cpu-fallback", fallbackRaw)
	failedAttempts := computeRecorder.snapshot()[before:]
	if len(failedAttempts) == 0 || hasComputeTestSuccess(failedAttempts, compute.Hash(fallbackRaw)) {
		t.Fatalf("fallback must follow a real failed remote attempt: %+v", failedAttempts)
	}
	checks = append(checks, "SIGTERM compute: existing proxy client attempts remote, falls back to same-wire CPU, backend sync and direct readback pass")
	// Refreshing from new connections also must keep previously stored codecs
	// readable after the encoder disappears; no client decoded cache survives.
	fresh := dial(gatewayRecorder.server.URL, "proxy", &http.Client{Transport: fence, Timeout: 5 * time.Second})
	defer fresh.Close()
	readComputeTestFile(t, ctx, fresh, "direct-remote", payload('A'))
	readComputeTestFile(t, ctx, fresh, "proxy-remote", payload('B'))
	readComputeTestFile(t, ctx, fresh, "cpu-fallback", fallbackRaw)
	checks = append(checks, "fresh proxy client decodes both remote and CPU representations with compute offline")
	// Migrate the real compute process's durable authority gate. The storage
	// Meta stays on epoch 1. An authenticated authority-2 control fixture reuses
	// the production gate alignment and Registry handler for the successor's
	// lease; this phase does not claim a complete Meta generation replacement.
	// Restarts keep the original epoch-1 offline config and durable directory.
	metaIdentity, err := cluster.LoadConfig(filepath.Join(credentials, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	oldAuthority, err := metaIdentity.Authority()
	if err != nil {
		t.Fatal(err)
	}
	computeIdentity, err := cluster.LoadConfig(filepath.Join(credentials, "compute-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	metaIdentity.AuthEpoch++
	metaIdentity.Incarnation, err = cluster.NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	newAuthority, err := metaIdentity.Authority()
	if err != nil {
		t.Fatal(err)
	}
	nextGate := cluster.AuthorityGateState{Version: cluster.ProtocolVersion, ClusterID: identity.ClusterID, NodeID: computeIdentity.NodeID, Epoch: metaIdentity.AuthEpoch, Incarnation: metaIdentity.Incarnation}
	local, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	current, err := compute.New(compute.Config{Local: local, Nodes: func() []compute.Member { return discovered.Members }, ForceRemote: true,
		Authorize: authorizeCompute(newAuthority), VerifyResponse: verifyComputeResponse(newAuthority), RemoteTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	gateHTTP := &http.Client{Timeout: time.Second}
	successorURL, successorRegistry, gateAcknowledgements, closeSuccessor := newComputeTestSuccessor(t, metaIdentity)
	defer closeSuccessor()
	successorArgs := append(append([]string(nil), computeArgs...), "--meta-server", successorURL)
	report["authority_transition_registration"] = "authenticated authority-2 control fixture using production alignComputeRegistration and Registry.Handle; real Compute subprocess retains the original epoch-1 offline configuration"
	for round := 0; round < 2; round++ {
		worker = start(fmt.Sprintf("compute-gate-%d", round), successorArgs...)
		waitComputeProcessHealth(t, ctx, computeURL, worker)
		lease, ok := successorRegistry.Lookup(computeIdentity.NodeID)
		if !ok || lease.AuthorityEpoch != nextGate.Epoch || lease.AuthorityIncarnation != nextGate.Incarnation || gateAcknowledgements.Load() < uint64(round+1) {
			t.Fatalf("round %d successor issued a lease without the current gate ACK: %+v ACKs=%d", round, lease, gateAcknowledgements.Load())
		}
		// The old real Meta must refuse registration rather than issue a lease
		// whose epoch would roll the restarted Compute's durable gate backward.
		former, err := cluster.DialRPC(ctx, metaURL+"/v1/control", computeIdentity.RPCConfig())
		if err != nil {
			t.Fatal(err)
		}
		var rejected cluster.NodeRegistration
		rejectedErr := former.Call(ctx, "node.register", lease, &rejected)
		_ = former.Close()
		if rejectedErr == nil || !strings.Contains(rejectedErr.Error(), "authority gate") || !rejected.Expires.IsZero() {
			t.Fatalf("round %d former Meta issued a lease across its stale gate: lease=%+v err=%v", round, rejected, rejectedErr)
		}

		oldJob := compute.Job{Version: compute.Version, Operation: compute.EncodeOperation, NodeID: computeIdentity.NodeID,
			StorageIncarnation: discovered.Members[0].StorageIncarnation, RequestID: fmt.Sprintf("old-authority-%d", round), Algorithm: "gzip", RawHash: compute.Hash(fallbackRaw), RawSize: int64(len(fallbackRaw))}
		oldRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, computeURL+compute.EncodePath, bytes.NewReader(fallbackRaw))
		if err != nil {
			t.Fatal(err)
		}
		oldRequest.Header.Set("Content-Type", "application/octet-stream")
		if err := compute.SetJob(oldRequest, oldJob); err != nil {
			t.Fatal(err)
		}
		if err := authorizeCompute(oldAuthority)(oldRequest, oldJob); err != nil {
			t.Fatal(err)
		}
		if round == 0 {
			if err := cluster.InstallAuthorityGate(ctx, gateHTTP, computeURL, *computeIdentity.OwnKeys, nextGate); err != nil {
				t.Fatal(err)
			}
		}
		oldResponse, err := gateHTTP.Do(oldRequest)
		if err != nil {
			t.Fatal(err)
		}
		_ = oldResponse.Body.Close()
		if oldResponse.StatusCode != http.StatusForbidden {
			t.Fatalf("round %d accepted valid old-epoch STS: status=%d", round, oldResponse.StatusCode)
		}
		var out, decoded bytes.Buffer
		if _, err := current.Encode(ctx, fallbackRaw, &out); err != nil || current.Stats().RemoteSuccess != uint64(round+1) || current.Stats().CPUFallbacks != 0 {
			t.Fatalf("authority-2 compute after restart=%t: stats=%+v err=%v", round == 1, current.Stats(), err)
		}
		if err := current.Decode(ctx, bytes.NewReader(out.Bytes()), &decoded); err != nil || !bytes.Equal(decoded.Bytes(), fallbackRaw) {
			t.Fatalf("authority-2 decoded bytes: %v", err)
		}
		worker.stop(t)
	}
	gateBytes, err := os.ReadFile(filepath.Join(root, "compute", "authority-gate.json"))
	var actualGate cluster.AuthorityGateState
	if err != nil || json.Unmarshal(gateBytes, &actualGate) != nil || actualGate != nextGate {
		t.Fatalf("compute authority gate not durable: %s %v", gateBytes, err)
	}
	report["compute_authority_gate"] = actualGate
	report["successor_gate_acknowledgements"] = gateAcknowledgements.Load()
	checks = append(checks, "authority-2 authenticated production registration handler ACKs the gate before leasing; former real Meta rejects registration without returning a lease", "durable compute gate epoch 1 to 2: valid old STS rejected, new STS performs verified remote encoding, restart with original config preserves epoch 2")
	report["checks"] = checks
	report["compute_events"] = computeRecorder.snapshot()
	report["gateway_compute_events"] = gatewayRecorder.snapshot()
}

// newComputeTestSuccessor supplies only the epoch-2 registration control plane.
// The gate and lease algorithms remain their production implementations; all
// Compute HTTP/codec/gate persistence is exercised in the product subprocess.
func newComputeTestSuccessor(t *testing.T, identity cluster.Config) (string, *cluster.Registry, *atomic.Uint64, func()) {
	t.Helper()
	registry, err := cluster.NewRegistry(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	client := &http.Client{Transport: transport, Timeout: time.Second}
	acknowledgements := &atomic.Uint64{}
	status := cm.Status{Role: cm.Leader, Epoch: identity.AuthEpoch, Incarnation: identity.Incarnation}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, Keys: identity.Identities, Handler: func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method != "node.register" && method != "node.heartbeat" {
			return nil, cluster.Error(cluster.CodePermissionDenied, "successor fixture only registers compute leases")
		}
		aligned, err := alignComputeRegistration(ctx, client, identity, status, p, method, raw)
		if err != nil {
			return nil, err
		}
		if method == "node.register" {
			acknowledgements.Add(1)
		}
		return registry.Handle(ctx, p, method, aligned)
	}})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/control", rpc)
	server := httptest.NewServer(mux)
	return server.URL, registry, acknowledgements, func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = rpc.Close(ctx)
		server.Close()
		transport.CloseIdleConnections()
	}
}

type computeTestGatewayFence struct {
	transport http.RoundTripper
	allowed   string
}

func (f *computeTestGatewayFence) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host != f.allowed {
		return nil, fmt.Errorf("test client can reach only Gateway, blocked %s", r.URL.Host)
	}
	return f.transport.RoundTrip(r)
}

type computeTestProcess struct {
	cmd  *exec.Cmd
	done chan error
	log  *os.File
	once sync.Once
}

func startComputeTestProcess(t *testing.T, root, name, binary string, args []string) *computeTestProcess {
	t.Helper()
	log, err := os.OpenFile(filepath.Join(root, name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	p := &computeTestProcess{cmd: exec.Command(binary, args...), done: make(chan error, 1), log: log}
	p.cmd.Stdout, p.cmd.Stderr = log, log
	if err := p.cmd.Start(); err != nil {
		_ = log.Close()
		t.Fatal(err)
	}
	go func() { p.done <- p.cmd.Wait(); close(p.done) }()
	return p
}

func (p *computeTestProcess) stop(t *testing.T) {
	t.Helper()
	p.once.Do(func() {
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-p.done:
			if err != nil {
				t.Errorf("process %d exited with error: %v", p.cmd.Process.Pid, err)
			}
		case <-time.After(5 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.done
			t.Errorf("process %d did not stop within 5 seconds", p.cmd.Process.Pid)
		}
		_ = p.log.Close()
	})
}

func computeTestURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return "http://" + l.Addr().String()
}

func waitComputeProcessHealth(t *testing.T, ctx context.Context, endpoint string, process *computeTestProcess) {
	t.Helper()
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		select {
		case err := <-process.done:
			t.Fatalf("process %d exited before health: %v", process.cmd.Process.Pid, err)
		default:
		}
		r, err := client.Get(endpoint + "/healthz")
		if err == nil {
			_ = r.Body.Close()
			if r.StatusCode == 200 {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("health timeout: %s: %v", endpoint, ctx.Err())
}

func writeComputeTestFile(t *testing.T, ctx context.Context, client *clusterfs.Client, name string, raw []byte) {
	t.Helper()
	file, err := client.CreateData(ctx, 1, name, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	if n, err := file.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
		t.Fatalf("write %s: n=%d err=%v", name, n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatalf("backend sync %s: %v", name, err)
	}
}

func readComputeTestFile(t *testing.T, ctx context.Context, client *clusterfs.Client, name string, want []byte) {
	t.Helper()
	entry, err := client.Lookup(ctx, 1, name)
	if err != nil {
		t.Fatal(err)
	}
	var file core.DataFile
	file, err = client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	got := make([]byte, len(want)+1)
	n, err := file.ReadAt(ctx, got, 0)
	if err != io.EOF || n != len(want) || !bytes.Equal(got[:n], want) {
		t.Fatalf("read %s: n=%d want=%d err=%v", name, n, len(want), err)
	}
}

type computeTestEvent struct {
	Path   string          `json:"path"`
	Job    compute.Job     `json:"job"`
	Result *compute.Result `json:"result,omitempty"`
	Status int             `json:"status"`
	Proof  bool            `json:"result_proof"`
}

type computeTestRecorder struct {
	server    *httptest.Server
	transport *http.Transport
	mu        sync.Mutex
	events    []computeTestEvent
}

func newComputeTestRecorder(t *testing.T, target string) *computeTestRecorder {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	recorder := &computeTestRecorder{transport: http.DefaultTransport.(*http.Transport).Clone()}
	recorder.transport.Proxy = nil
	proxy := httputil.NewSingleHostReverseProxy(u)
	proxy.Transport = recorder.transport
	add := func(event computeTestEvent) {
		recorder.mu.Lock()
		recorder.events = append(recorder.events, event)
		recorder.mu.Unlock()
	}
	proxy.ModifyResponse = func(r *http.Response) error {
		job, err := compute.RequestJob(r.Request)
		if err == nil {
			event := computeTestEvent{Path: r.Request.URL.Path, Job: job, Status: r.StatusCode}
			if result, err := compute.ResponseResult(r); err == nil {
				event.Result, event.Proof = &result, r.Header.Get(compute.ResultProofHeader) != ""
			}
			add(event)
		}
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, _ error) {
		if job, err := compute.RequestJob(r); err == nil {
			add(computeTestEvent{Path: r.URL.Path, Job: job, Status: 502})
		}
		http.Error(w, "test observed unavailable upstream", 502)
	}
	recorder.server = httptest.NewServer(proxy)
	return recorder
}

func (r *computeTestRecorder) snapshot() []computeTestEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]computeTestEvent(nil), r.events...)
}

func (r *computeTestRecorder) close() { r.server.Close(); r.transport.CloseIdleConnections() }

func hasComputeTestSuccess(events []computeTestEvent, hash string) bool {
	for _, event := range events {
		if event.Status == 200 && event.Job.RawHash == hash && event.Result != nil && event.Result.Codec == "gzip" && event.Result.EncodedSize < event.Job.RawSize && event.Proof {
			return true
		}
	}
	return false
}

func hasComputeTestRoute(events []computeTestEvent, path string) bool {
	for _, event := range events {
		if event.Path == path && event.Status == 200 && event.Result != nil {
			return true
		}
	}
	return false
}
