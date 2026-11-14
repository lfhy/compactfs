package cluster_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	compute "github.com/lfhy/compactfs/codec/cluster"
	"github.com/lfhy/compactfs/codec/worker"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	control "github.com/lfhy/compactfs/fs/cluster"
)

type secretKey struct{}
type authHarness struct{ authority *control.Authority }

func newAuth(t testing.TB) *authHarness {
	t.Helper()
	a, err := control.NewAuthority(control.AuthorityConfig{ClusterID: "compute-tests", Incarnation: "cluster-inc", Nodes: map[string]control.NodeKeys{"compute-a": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}})
	if err != nil {
		t.Fatal(err)
	}
	return &authHarness{a}
}
func (a *authHarness) authorize(r *http.Request, j compute.Job) error {
	grant := control.Grant{NamespaceID: j.NamespaceID, TargetNodeID: j.NodeID, StorageIncarnation: j.StorageIncarnation, Operation: compute.EncodeOperation, PlanID: j.RequestID, Objects: []control.ObjectScope{{ID: j.RequestID, Size: j.RawSize, Hash: j.RawHash}}, Expires: time.Now().Add(time.Minute)}
	credentials, err := a.authority.Issue("metadata-writer", grant)
	if err != nil {
		return err
	}
	if err = control.SignRequest(r, credentials, control.RequestScope{TargetNodeID: j.NodeID, Operation: compute.EncodeOperation, RequestID: j.RequestID, Object: grant.Objects[0]}); err != nil {
		return err
	}
	r.Header.Set("X-Test-Compute-Job-Proof", control.SignResponseProof(credentials.SecretAccessKey, []byte(r.Header.Get(compute.JobHeader))))
	*r = *r.WithContext(context.WithValue(r.Context(), secretKey{}, credentials.SecretAccessKey))
	return nil
}
func (a *authHarness) verifyRequest(r *http.Request, j compute.Job) error {
	v, err := a.authority.VerifyRequest(r, j.NodeID, compute.EncodeOperation, control.ObjectScope{ID: j.RequestID, Size: j.RawSize, Hash: j.RawHash})
	if err != nil {
		return err
	}
	if v.Claims.Grant.NamespaceID != j.NamespaceID || v.Claims.Grant.StorageIncarnation != j.StorageIncarnation {
		return errors.New("incarnation grant mismatch")
	}
	_, secret, err := a.authority.VerifyCredentials(r.Header.Get(control.HeaderAccessKey), r.Header.Get(control.HeaderSecurityToken), j.NodeID)
	if err != nil {
		return err
	}
	return control.VerifyResponseProof(secret, []byte(r.Header.Get(compute.JobHeader)), r.Header.Get("X-Test-Compute-Job-Proof"))
}
func (a *authHarness) sign(r *http.Request, result compute.Result, h http.Header) error {
	_, secret, err := a.authority.VerifyCredentials(r.Header.Get(control.HeaderAccessKey), r.Header.Get(control.HeaderSecurityToken), result.Job.NodeID)
	if err != nil {
		return err
	}
	h.Set("X-Test-Compute-Result-Proof", control.SignResponseProof(secret, []byte(h.Get(compute.ResultHeader))))
	return nil
}
func (a *authHarness) verifyResponse(r *http.Response, result compute.Result) error {
	secret, _ := r.Request.Context().Value(secretKey{}).(string)
	return control.VerifyResponseProof(secret, []byte(r.Header.Get(compute.ResultHeader)), r.Header.Get("X-Test-Compute-Result-Proof"))
}
func gzip(t testing.TB) codec.Codec {
	t.Helper()
	v, err := codec.NewGzip(1)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
func makeServer(t testing.TB, a *authHarness, c codec.Codec) (*compute.Server, *httptest.Server) {
	s, h, _ := makeServerWithCompletion(t, a, c)
	return s, h
}

// The first response can be consumed before ServeHTTP publishes completion
// statistics. Observe handler return when a test needs to keep serving requests.
func makeServerWithCompletion(t testing.TB, a *authHarness, c codec.Codec) (*compute.Server, *httptest.Server, <-chan struct{}) {
	t.Helper()
	s, err := compute.NewServer(compute.ServerConfig{NodeID: "compute-a", StorageIncarnation: "compute-inc", Codecs: map[string]codec.Codec{"gzip": c}, Authorize: a.verifyRequest, SignResponse: a.sign, MaxConcurrent: 2, QueueDepth: 2})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var first sync.Once
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.ServeHTTP(w, r)
		first.Do(func() { close(done) })
	}))
	t.Cleanup(h.Close)
	return s, h, done
}
func makeClient(t testing.TB, a *authHarness, url string, change func(*compute.Config)) *compute.Codec {
	t.Helper()
	cfg := compute.Config{Local: gzip(t), Nodes: func() []compute.Member {
		return []compute.Member{{NodeID: "compute-a", StorageIncarnation: "compute-inc", Endpoint: url, Algorithms: []string{"gzip"}, EncodeBytesPerSecond: 1 << 30, MaxConcurrent: 2}}
	}, Authorize: a.authorize, VerifyResponse: a.verifyResponse, ForceRemote: true, RemoteTimeout: time.Second}
	if change != nil {
		change(&cfg)
	}
	c, err := compute.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
func encode(t testing.TB, c codec.Codec, raw []byte) (codec.Stats, []byte) {
	t.Helper()
	var out bytes.Buffer
	stats, err := c.Encode(context.Background(), raw, &out)
	if err != nil {
		t.Fatal(err)
	}
	return stats, out.Bytes()
}
func decode(t testing.TB, c codec.Codec, encoded, expected []byte) {
	t.Helper()
	var out bytes.Buffer
	if err := c.Decode(context.Background(), bytes.NewReader(encoded), &out); err != nil || !bytes.Equal(out.Bytes(), expected) {
		t.Fatalf("decode mismatch: %v", err)
	}
}

func TestAuthenticatedRemoteCompressionAndChunkStore(t *testing.T) {
	a := newAuth(t)
	server, h, completed := makeServerWithCompletion(t, a, gzip(t))
	client := makeClient(t, a, h.URL, nil)
	raw := bytes.Repeat([]byte("remote computation must precede storage"), 8192)
	stats, encoded := encode(t, client, raw)
	computeAwait(t, completed)
	if stats.Name != "gzip" || len(encoded) >= len(raw) || client.Stats().RemoteSuccess != 1 || server.Stats().Completed != 1 {
		t.Fatalf("not remotely compressed: %+v %+v", stats, client.Stats())
	}
	decode(t, client, encoded, raw)
	// A real Local chunk store receives the already selected representation.
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &chunk.Store{Backend: local, Codec: client}
	ref, err := store.Put(context.Background(), raw)
	if err != nil || ref.Codec != "gzip" {
		t.Fatalf("chunk Put: %+v %v", ref, err)
	}
	var got bytes.Buffer
	err = store.Get(context.Background(), ref, &got)
	if err != nil || !bytes.Equal(got.Bytes(), raw) {
		t.Fatalf("chunk Get: %v", err)
	}
	// Historical decoding follows the stored codec after the encoder changes.
	store.Codec = codec.Raw{}
	got.Reset()
	err = store.Get(context.Background(), ref, &got)
	if err != nil || !bytes.Equal(got.Bytes(), raw) {
		t.Fatalf("historical gzip ref after raw selection: %v", err)
	}
}

func TestNoSavingIsRawAndNodeFailureUsesSameCPUAlgorithm(t *testing.T) {
	a := newAuth(t)
	_, h := makeServer(t, a, gzip(t))
	client := makeClient(t, a, h.URL, nil)
	raw := []byte("tiny")
	stats, encoded := encode(t, client, raw)
	if stats.Name != "raw" || !bytes.Equal(encoded, raw) {
		t.Fatal("expanding encoding did not select raw")
	}
	h.Close()
	raw = bytes.Repeat([]byte("cpu fallback same wire algorithm"), 4096)
	stats, encoded = encode(t, client, raw)
	if stats.Name != "gzip" || client.Stats().CPUFallbacks != 1 {
		t.Fatalf("fallback: %+v %+v", stats, client.Stats())
	}
	decode(t, client, encoded, raw)
}

func TestCostSchedulerUsesCapabilityQueueAndNetwork(t *testing.T) {
	a := newAuth(t)
	server, h, completed := makeServerWithCompletion(t, a, gzip(t))
	raw := bytes.Repeat([]byte("cost"), 1<<16)
	var network atomic.Int64
	network.Store(1 << 30)
	var queue atomic.Int64
	client := makeClient(t, a, h.URL, func(cfg *compute.Config) {
		cfg.ForceRemote = false
		cfg.LocalBytesPerSecond = 16 << 20
		cfg.Nodes = func() []compute.Member {
			return []compute.Member{
				{NodeID: "wrong-algorithm", StorageIncarnation: "other", Endpoint: h.URL, Algorithms: []string{"zstd"}, EncodeBytesPerSecond: 1 << 30},
				{NodeID: "compute-a", StorageIncarnation: "compute-inc", Endpoint: h.URL, Algorithms: []string{"gzip"}, EncodeBytesPerSecond: 1 << 30, NetworkBytesPerSecond: float64(network.Load()), QueueDepth: int(queue.Load()), MaxConcurrent: 1},
			}
		}
	})
	_, _ = encode(t, client, raw)
	computeAwait(t, completed)
	if server.Stats().Completed != 1 {
		t.Fatal("fast compute service not selected")
	}
	network.Store(1 << 10)
	_, _ = encode(t, client, raw)
	if server.Stats().Completed != 1 {
		t.Fatal("sent raw over expensive network")
	}
	network.Store(1 << 30)
	queue.Store(4000)
	_, _ = encode(t, client, raw)
	if server.Stats().Completed != 1 {
		t.Fatal("ignored reported queue cost")
	}
	if client.Stats().LocalSelections != 2 {
		t.Fatalf("cost decisions: %+v", client.Stats())
	}
}

func TestRemoteTimeoutFallsBackButCallerCancellationDoesNot(t *testing.T) {
	a := newAuth(t)
	var requests atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests.Add(1)
		<-r.Context().Done()
	}))
	defer h.Close()
	client := makeClient(t, a, h.URL, func(cfg *compute.Config) { cfg.RemoteTimeout = 20 * time.Millisecond })
	raw := bytes.Repeat([]byte("timeout"), 4096)
	stats, out := encode(t, client, raw)
	if stats.Name != "gzip" || client.Stats().CPUFallbacks != 1 {
		t.Fatal("remote timeout did not use CPU")
	}
	decode(t, client, out, raw)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	var dst bytes.Buffer
	go func() { _, err := client.Encode(ctx, raw, &dst); done <- err }()
	deadline := time.After(time.Second)
	for requests.Load() < 2 {
		select {
		case <-deadline:
			t.Fatal("second request not started")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("caller cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled remote compression stuck")
	}
	if dst.Len() != 0 || client.Stats().Active != 0 || client.Stats().QueueDepth != 0 {
		t.Fatal("cancellation leaked output or resources")
	}
}

func writeResult(t *testing.T, a *authHarness, w http.ResponseWriter, r *http.Request, result compute.Result, data []byte) {
	t.Helper()
	b, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	w.Header().Set(compute.ResultHeader, base64.RawURLEncoding.EncodeToString(b))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmtInt(len(data)))
	if err = a.sign(r, result, w.Header()); err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write(data)
}
func TestSignedWrongRawAndOversizeDecodedResultsAreRejected(t *testing.T) {
	for _, oversize := range []bool{false, true} {
		t.Run(fmtInt(boolInt(oversize)), func(t *testing.T) {
			a := newAuth(t)
			raw := bytes.Repeat([]byte("expected raw bytes"), 4096)
			other := bytes.Repeat([]byte("x"), len(raw))
			if oversize {
				other = append(other, other...)
			}
			_, wrong := encode(t, gzip(t), other)
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				j, err := compute.RequestJob(r)
				if err != nil || a.verifyRequest(r, j) != nil {
					http.Error(w, "unauthorized", 403)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				result := compute.Result{Version: compute.Version, Job: j, Codec: "gzip", EncodedHash: compute.Hash(wrong), EncodedSize: int64(len(wrong))}
				writeResult(t, a, w, r, result, wrong)
			}))
			defer h.Close()
			client := makeClient(t, a, h.URL, nil)
			stats, out := encode(t, client, raw)
			if stats.Name != "gzip" || client.Stats().RemoteSuccess != 0 || client.Stats().CPUFallbacks != 1 {
				t.Fatal("signed corrupt compute result accepted")
			}
			decode(t, client, out, raw)
		})
	}
}

func TestWholeJobProofAndResponseProofAreRequired(t *testing.T) {
	a := newAuth(t)
	server, h := makeServer(t, a, gzip(t))
	raw := bytes.Repeat([]byte("authenticated metadata"), 1024)
	client := makeClient(t, a, h.URL, func(cfg *compute.Config) {
		cfg.Authorize = func(r *http.Request, j compute.Job) error {
			if err := a.authorize(r, j); err != nil {
				return err
			}
			j.RequestID = "tampered-request"
			return compute.SetJob(r, j)
		}
	})
	_, _ = encode(t, client, raw)
	if server.Stats().Completed != 0 || client.Stats().CPUFallbacks != 1 {
		t.Fatal("tampered job accepted")
	}
	client = makeClient(t, a, h.URL, func(cfg *compute.Config) {
		cfg.VerifyResponse = func(r *http.Response, result compute.Result) error {
			r.Header.Set("X-Test-Compute-Result-Proof", "bad")
			return a.verifyResponse(r, result)
		}
	})
	_, _ = encode(t, client, raw)
	if client.Stats().RemoteSuccess != 0 || client.Stats().CPUFallbacks != 1 {
		t.Fatal("unauthenticated response accepted")
	}
}

func TestApprovedComputeForwardPreservesAuthentication(t *testing.T) {
	a := newAuth(t)
	server, upstream, completed := makeServerWithCompletion(t, a, gzip(t))
	forward, err := compute.NewForwarder(compute.ForwardConfig{Authorize: a.verifyRequest, Resolve: func(j compute.Job) (string, error) {
		if j.NodeID != "compute-a" || j.StorageIncarnation != "compute-inc" {
			return "", errors.New("unapproved compute service")
		}
		return upstream.URL, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer forward.Close()
	gateway := httptest.NewServer(forward)
	defer gateway.Close()
	client := makeClient(t, a, gateway.URL+"/nodes/compute-a", nil)
	raw := bytes.Repeat([]byte("gateway compute forward"), 4096)
	stats, out := encode(t, client, raw)
	computeAwait(t, completed)
	if stats.Name != "gzip" || client.Stats().RemoteSuccess != 1 || server.Stats().Completed != 1 {
		t.Fatalf("compute forward: %+v %+v", stats, client.Stats())
	}
	decode(t, client, out, raw)
	// A different route cannot reuse an authenticated job's node identity.
	client = makeClient(t, a, gateway.URL+"/nodes/unapproved", nil)
	_, _ = encode(t, client, raw)
	if client.Stats().CPUFallbacks != 1 || server.Stats().Completed != 1 {
		t.Fatal("forward accepted unrelated logical node route")
	}
}

type blockingCodec struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (*blockingCodec) Name() string { return "gzip" }
func (c *blockingCodec) Encode(ctx context.Context, raw []byte, w io.Writer) (codec.Stats, error) {
	c.once.Do(func() { close(c.started) })
	select {
	case <-ctx.Done():
		return codec.Stats{}, ctx.Err()
	case <-c.release:
		return codec.Stats{}, errors.New("released")
	}
}
func (*blockingCodec) Decode(context.Context, io.Reader, io.Writer) error {
	return errors.New("unused")
}
func TestServerBoundedQueueRejectsBeforeReadingBody(t *testing.T) {
	a := newAuth(t)
	block := &blockingCodec{started: make(chan struct{}), release: make(chan struct{})}
	defer close(block.release)
	s, err := compute.NewServer(compute.ServerConfig{NodeID: "compute-a", StorageIncarnation: "compute-inc", Codecs: map[string]codec.Codec{"gzip": block}, MaxConcurrent: 1, QueueDepth: 1, Authorize: a.verifyRequest, SignResponse: a.sign})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request := func(ctx context.Context, id string, body io.Reader) (*http.Request, error) {
		r := httptest.NewRequest(http.MethodPost, compute.EncodePath, body).WithContext(ctx)
		r.ContentLength = 4
		r.Header.Set("Content-Type", "application/octet-stream")
		j := compute.Job{Version: compute.Version, Operation: compute.EncodeOperation, NodeID: "compute-a", StorageIncarnation: "compute-inc", RequestID: id, Algorithm: "gzip", RawHash: compute.Hash([]byte("data")), RawSize: 4}
		_ = compute.SetJob(r, j)
		return r, a.authorize(r, j)
	}
	for _, id := range []string{"active", "queued"} {
		r, err := request(ctx, id, bytes.NewReader([]byte("data")))
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() { defer wg.Done(); s.ServeHTTP(httptest.NewRecorder(), r) }()
		if id == "active" {
			<-block.started
		}
	}
	deadline := time.Now().Add(time.Second)
	for s.Stats().QueueDepth != 1 {
		if time.Now().After(deadline) {
			t.Fatal("queue not reached")
		}
		time.Sleep(time.Millisecond)
	}
	body := &observedReader{Reader: bytes.NewReader([]byte("data"))}
	r, err := request(context.Background(), "rejected", body)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, r)
	if rec.Code != 503 || body.reads != 0 {
		t.Fatalf("unbounded queue status=%d reads=%d", rec.Code, body.reads)
	}
	cancel()
	wg.Wait()
	if s.Stats().Active != 0 || s.Stats().QueueDepth != 0 {
		t.Fatal("canceled queue leaked slots")
	}
}

type observedReader struct {
	io.Reader
	reads int
}

func (r *observedReader) Read(p []byte) (int, error) { r.reads++; return r.Reader.Read(p) }

func TestExistingWorkerCanServeCompute(t *testing.T) {
	// Existing Unix-socket workers remain the owners of CPU/FPGA implementations.
	server, err := worker.NewServer(worker.ServerOptions{Codecs: map[string]codec.Codec{"gzip": gzip(t)}, Concurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	socket := t.TempDir() + "/worker.sock"
	listener, err := worker.ListenUnix(socket)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: server, ReadHeaderTimeout: time.Second}
	defer httpServer.Close()
	go func() { _ = httpServer.Serve(listener) }()
	wc := worker.NewClient(socket, time.Second)
	defer wc.Close()
	deadline := time.Now().Add(time.Second)
	for {
		if _, err = wc.Connect(context.Background()); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	a := newAuth(t)
	_, h := makeServer(t, a, wc.Codec("gzip"))
	client := makeClient(t, a, h.URL, nil)
	raw := bytes.Repeat([]byte("independent existing worker"), 4096)
	_, encoded := encode(t, client, raw)
	decode(t, client, encoded, raw)
	if client.Stats().RemoteSuccess != 1 {
		t.Fatal("worker-backed remote encode did not succeed")
	}
	stats, encoded := encode(t, client, []byte("tiny"))
	if stats.Name != "raw" || string(encoded) != "tiny" || client.Stats().RemoteSuccess != 2 {
		t.Fatal("worker raw marker was not preserved")
	}
}

func TestSupportedWireAlgorithmsAndHardwareProducerAlias(t *testing.T) {
	for _, name := range []string{"gzip", "lz4", "zstd", "minlz", "fpga-gzip"} {
		t.Run(name, func(t *testing.T) {
			var cpu codec.Codec
			algorithm := strings.TrimPrefix(name, "fpga-")
			switch algorithm {
			case "gzip":
				cpu = gzip(t)
			case "lz4":
				cpu = codec.LZ4{}
			case "zstd":
				v, err := codec.NewZstd(1)
				if err != nil {
					t.Fatal(err)
				}
				cpu = v
			case "minlz":
				v, err := codec.NewMinLZ(1)
				if err != nil {
					t.Fatal(err)
				}
				cpu = v
			}
			primary := cpu
			if name != algorithm {
				primary = producerAlias{Codec: cpu, producer: name}
			}
			a := newAuth(t)
			server, err := compute.NewServer(compute.ServerConfig{NodeID: "compute-a", StorageIncarnation: "compute-inc", Codecs: map[string]codec.Codec{algorithm: primary}, Authorize: a.verifyRequest, SignResponse: a.sign})
			if err != nil {
				t.Fatal(err)
			}
			h := httptest.NewServer(server)
			defer h.Close()
			client := makeClient(t, a, h.URL, func(cfg *compute.Config) {
				cfg.Local = cpu
				cfg.Nodes = func() []compute.Member {
					return []compute.Member{{NodeID: "compute-a", StorageIncarnation: "compute-inc", Endpoint: h.URL, Algorithms: []string{algorithm}}}
				}
			})
			raw := bytes.Repeat([]byte("wire format stays stable across CPU and hardware producers"), 2048)
			stats, out := encode(t, client, raw)
			if stats.Name != algorithm || client.Stats().RemoteSuccess != 1 {
				t.Fatalf("wire format: %+v %+v", stats, client.Stats())
			}
			decode(t, cpu, out, raw)
			stats, out = encode(t, client, []byte("tiny"))
			if stats.Name != "raw" || string(out) != "tiny" {
				t.Fatalf("no-saving result: %+v", stats)
			}
			h.Close()
			stats, out = encode(t, client, raw)
			if stats.Name != algorithm || client.Stats().CPUFallbacks != 1 {
				t.Fatalf("same-algorithm CPU fallback: %+v %+v", stats, client.Stats())
			}
			decode(t, cpu, out, raw)
		})
	}
}

type producerAlias struct {
	codec.Codec
	producer string
}

func (c producerAlias) Name() string { return c.producer }
func (c producerAlias) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	stats, err := c.Codec.Encode(ctx, raw, dst)
	stats.Name = c.producer
	return stats, err
}

func fmtInt(n int) string { return strconv.Itoa(n) }
func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
