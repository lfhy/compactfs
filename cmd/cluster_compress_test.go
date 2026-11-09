package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	compute "github.com/lfhy/compactfs/codec/cluster"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterfs"
	lfhflag "github.com/lfhy/flag"
)

type testComputeSecret struct{}

type injectedTestCodec struct {
	codec.Codec
	encodes atomic.Int64
	closes  atomic.Int64
}

func (c *injectedTestCodec) Encode(ctx context.Context, raw []byte, dst io.Writer) (codec.Stats, error) {
	c.encodes.Add(1)
	return c.Codec.Encode(ctx, raw, dst)
}

func (c *injectedTestCodec) close() error { c.closes.Add(1); return nil }

func compressionOptions(t *testing.T, server bool) *clusterCompressionOptions {
	t.Helper()
	flags := lfhflag.NewFlagSet("compute-test", lfhflag.ContinueOnError)
	options := bindClusterCompressionFlags(flags, server)
	if err := flags.Parse(nil); err != nil {
		t.Fatal(err)
	}
	return options
}
func computeIdentities(t *testing.T) (cluster.Config, cluster.Config) {
	t.Helper()
	base := cluster.Config{Version: cluster.ProtocolVersion, ClusterID: "cluster", Incarnation: "cluster-inc", MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", AuthEpoch: 1}
	meta := base
	meta.Role = "meta"
	meta.NodeID = "meta"
	meta.NodeKeys = map[string]cluster.NodeKeys{"meta": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}}
	meta.Identities = map[string]cluster.Identity{}
	configs := map[string]cluster.Config{}
	if err := addComputeIdentities(base, &meta, configs, 1); err != nil {
		t.Fatal(err)
	}
	return meta, configs["compute-1.json"]
}
func TestComputeIdentityScopeAndWholeJobProof(t *testing.T) {
	meta, cfg := computeIdentities(t)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Role != "compress" || len(cfg.NodeKeys) != 0 || len(cfg.Identities) != 0 || cfg.OwnKeys == nil {
		t.Fatal("compute role contains authority keys")
	}
	ma, err := meta.Authority()
	if err != nil {
		t.Fatal(err)
	}
	ca, err := cfg.Authority()
	if err != nil {
		t.Fatal(err)
	}
	j := compute.Job{Version: compute.Version, Operation: compute.EncodeOperation, NodeID: cfg.NodeID, StorageIncarnation: "instance", RequestID: "request", Algorithm: "gzip", RawHash: compute.Hash([]byte("data")), RawSize: 4}
	r := httptest.NewRequest(http.MethodPost, compute.EncodePath, bytes.NewReader([]byte("data")))
	_ = compute.SetJob(r, j)
	if err := authorizeCompute(ma)(r, j); err != nil {
		t.Fatal(err)
	}
	if err := verifyComputeRequest(ca, r, j); err != nil {
		t.Fatal(err)
	}
	changed := j
	changed.Algorithm = "lz4"
	_ = compute.SetJob(r, changed)
	if err := verifyComputeRequest(ca, r, changed); err == nil {
		t.Fatal("algorithm not included in authenticated job")
	}
	changed = j
	changed.StorageIncarnation = "replacement"
	if err := verifyComputeRequest(ca, r, changed); err == nil {
		t.Fatal("incarnation was not granted precisely")
	}
}

func TestCompressServiceRegistersLoadAndMetaActuallyOffloads(t *testing.T) {
	meta, cfg := computeIdentities(t)
	registry, err := cluster.NewRegistry(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: meta.ClusterID, NodeID: meta.NodeID, Keys: meta.Identities, Handler: registry.Handle})
	if err != nil {
		t.Fatal(err)
	}
	metaHTTP := httptest.NewServer(rpc)
	defer metaHTTP.Close()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = rpc.Close(ctx)
	}()
	cfg.MetaServer = metaHTTP.URL
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	command := &serverCommand{listen: "127.0.0.1:0", directory: t.TempDir(), config: filepath.Join(t.TempDir(), "compute.json"), heartbeat: 20 * time.Millisecond, compression: compressionOptions(t, true)}
	done := make(chan error, 1)
	go func() { done <- command.runCompress(ctx, cfg) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("compute service did not stop")
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	var registration cluster.NodeRegistration
	for {
		n, ok := registry.Lookup(cfg.NodeID)
		if ok {
			registration = n
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("compute did not register")
		}
		time.Sleep(time.Millisecond)
	}
	member, ok := computeMember(registration)
	if !ok || len(member.Algorithms) != 1 || member.Algorithms[0] != "gzip" || member.MaxConcurrent != 4 || member.EncodeBytesPerSecond <= 0 {
		t.Fatalf("registration missing scheduler metadata: %+v", registration)
	}
	ma, err := meta.Authority()
	if err != nil {
		t.Fatal(err)
	}
	options := compressionOptions(t, false)
	options.force = true
	value, closeCodec, err := newMetaCompression(ma, registry, &mountOptions{codecName: "gzip", gzipLevel: 1}, options)
	if err != nil {
		t.Fatal(err)
	}
	defer closeCodec()
	raw := bytes.Repeat([]byte("registered compute node performs actual work"), 4096)
	var out bytes.Buffer
	stats, err := value.Encode(context.Background(), raw, &out)
	if err != nil || stats.Name != "gzip" || value.(*compute.Codec).Stats().RemoteSuccess != 1 {
		t.Fatalf("registered capability without actual offload: %+v %v", stats, err)
	}
	var decoded bytes.Buffer
	if err := value.Decode(context.Background(), bytes.NewReader(out.Bytes()), &decoded); err != nil || !bytes.Equal(decoded.Bytes(), raw) {
		t.Fatalf("compute result: %v", err)
	}
	// Killing the compute service must preserve CPU writes with the same format.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
		done <- nil
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown blocked")
	}
	out.Reset()
	stats, err = value.Encode(context.Background(), raw, &out)
	if err != nil || stats.Name != "gzip" || value.(*compute.Codec).Stats().CPUFallbacks != 1 {
		t.Fatalf("stopped compute did not use CPU: %+v %v", stats, err)
	}
}

func TestComputeProxyTraversesGatewayAndMetaForwarder(t *testing.T) {
	meta, cfg := computeIdentities(t)
	clientSecret := strings.Repeat("c", 32)
	meta.Identities["proxy-client"] = cluster.Identity{Principal: "proxy-client", SecretAccessKey: clientSecret, Roles: []string{"client"}}
	authority, err := meta.Authority()
	if err != nil {
		t.Fatal(err)
	}
	registry, err := cluster.NewRegistry(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	metaOptions := compressionOptions(t, false)
	serverOptions := compressionOptions(t, true)
	computeRPC, err := newComputeRPCHandler(authority, registry, metaOptions)
	if err != nil {
		t.Fatal(err)
	}
	handler := func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if strings.HasPrefix(method, "compute.") {
			return computeRPC(ctx, p, method, raw)
		}
		return registry.Handle(ctx, p, method, raw)
	}
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: meta.ClusterID, NodeID: meta.NodeID, Keys: meta.Identities, Handler: handler})
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close(context.Background())
	computeForward, err := newComputeForwarder(authority, registry, metaOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer computeForward.Close()
	metaMux := http.NewServeMux()
	metaMux.Handle("/v1/control", rpc)
	metaMux.Handle("/nodes/", clusterNodeHandler(http.NotFoundHandler(), computeForward))
	metaHTTP := httptest.NewServer(metaMux)
	defer metaHTTP.Close()
	proxy, transport, err := clusterGateway(metaHTTP.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.CloseIdleConnections()
	gateway := httptest.NewServer(proxy)
	defer gateway.Close()

	cfg.MetaServer = metaHTTP.URL
	command := &serverCommand{listen: "127.0.0.1:0", directory: t.TempDir(), config: filepath.Join(t.TempDir(), "compute.json"), heartbeat: 20 * time.Millisecond, compression: serverOptions, publicDomain: gateway.URL + "/nodes/" + cfg.NodeID}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- command.runCompress(ctx, cfg) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("compute service did not stop")
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if n, ok := registry.Lookup(cfg.NodeID); ok && len(n.PublicEndpoints) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("compute did not register a public route")
		}
		time.Sleep(time.Millisecond)
	}

	client, err := cluster.DialRPC(ctx, metaHTTP.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: meta.ClusterID, NodeID: meta.NodeID, AccessKeyID: "proxy-client", SecretAccessKey: clientSecret})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var discovered clusterfs.ComputeMembers
	if err := client.Call(ctx, "compute.members", struct{}{}, &discovered); err != nil {
		t.Fatal(err)
	}
	if len(discovered.Members) != 1 || len(discovered.Members[0].Endpoint) == 0 || discovered.Members[0].Endpoint != gateway.URL+"/nodes/"+cfg.NodeID {
		t.Fatalf("public compute discovery: %+v", discovered)
	}
	local, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	value, err := compute.New(compute.Config{
		Local: local, Nodes: func() []compute.Member { return discovered.Members },
		MaxChunkBytes: discovered.Policy.MaxChunkBytes, MaxConcurrent: discovered.Policy.MaxConcurrent, QueueDepth: discovered.Policy.QueueDepth,
		RemoteTimeout: discovered.Policy.RemoteTimeout, MinBytes: discovered.Policy.MinBytes, LocalBytesPerSecond: discovered.Policy.LocalBytesPerSecond,
		NetworkBytesPerSecond: discovered.Policy.NetworkBytesPerSecond, RoundTrip: discovered.Policy.RoundTrip, EstimatedRatio: discovered.Policy.EstimatedRatio,
		ForceRemote: true,
		Authorize: func(r *http.Request, job compute.Job) error {
			var plan clusterfs.ComputePlan
			if err := client.Call(r.Context(), "compute.plan", job, &plan); err != nil {
				return err
			}
			if plan.Job != job {
				return errors.New("compute plan mismatch")
			}
			scope := cluster.RequestScope{TargetNodeID: job.NodeID, Operation: compute.EncodeOperation, Object: cluster.ObjectScope{ID: job.RequestID, Size: job.RawSize, Hash: job.RawHash}, RequestID: job.RequestID}
			if err := cluster.SignRequest(r, plan.Credentials, scope); err != nil {
				return err
			}
			r.Header.Set(compute.JobProofHeader, cluster.SignResponseProof(plan.Credentials.SecretAccessKey, compute.JobProof(job)))
			*r = *r.WithContext(context.WithValue(r.Context(), testComputeSecret{}, plan.Credentials.SecretAccessKey))
			return nil
		},
		VerifyResponse: func(r *http.Response, result compute.Result) error {
			secret, ok := r.Request.Context().Value(testComputeSecret{}).(string)
			if !ok {
				return errors.New("missing proxy response secret")
			}
			proof := compute.ResultProof(r.Request.Header.Get(cluster.HeaderRequestID), result, r.Header, r.StatusCode)
			return cluster.VerifyResponseProof(secret, proof, r.Header.Get(compute.ResultProofHeader))
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer value.Close()
	raw := bytes.Repeat([]byte("gateway to meta to accelerator"), 8192)
	var out bytes.Buffer
	stats, err := value.Encode(ctx, raw, &out)
	if err != nil || stats.Name != "gzip" || value.Stats().RemoteSuccess != 1 {
		t.Fatalf("proxied compute: stats=%+v scheduler=%+v err=%v", stats, value.Stats(), err)
	}
	var decoded bytes.Buffer
	if err := value.Decode(ctx, bytes.NewReader(out.Bytes()), &decoded); err != nil || !bytes.Equal(decoded.Bytes(), raw) {
		t.Fatalf("proxied compute decode: %v", err)
	}
}

func TestMetaStorageOwnsAndUsesInjectedComputeCodec(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "config.toml")
	content := fmt.Sprintf(`[storage]
backend_type = 'local'
backend = '%s'
metadata = '%s'
cache = ''
metadata_backup = false
[compression]
codec = 'gzip'
chunk_size = '64KiB'
[worker]
mode = 'local'
[read]
cache_bytes = '0'
[writeback]
enabled = false
sync_mode = 'backend'
`, filepath.Join(root, "objects"), filepath.Join(root, "metadata.db"))
	if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("--config", config, "/mnt/test"); err != nil {
		t.Fatal(err)
	}
	local, err := chunk.CPUCodec("gzip")
	if err != nil {
		t.Fatal(err)
	}
	injected := &injectedTestCodec{Codec: local}
	storage, err := openStorageWithCodec(mount.opts, injected, injected.close)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
		if injected.closes.Load() != 1 {
			t.Fatalf("injected codec close count=%d", injected.closes.Load())
		}
	}()
	ctx := context.Background()
	file, err := storage.FileSystem.CreateFile(ctx, 1, "compute-codec", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("Meta ordinary file writes use the injected compute codec"), 4096)
	if _, err := file.WriteAt(ctx, payload, 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if injected.encodes.Load() == 0 {
		t.Fatal("core bypassed injected codec")
	}
	got := make([]byte, len(payload))
	if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
		t.Fatalf("injected codec readback: n=%d err=%v equal=%t", n, err, bytes.Equal(got, payload))
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMetaStorageClosesInjectedCodecOnEarlyValidationFailure(t *testing.T) {
	for name, invalidate := range map[string]func(*mountOptions){
		"remote":   func(o *mountOptions) { o.remoteServer = "http://127.0.0.1:1" },
		"metadata": func(o *mountOptions) { o.metadataEngine = "unknown" },
		"chunking": func(o *mountOptions) { o.chunkSizeText = "invalid" },
	} {
		t.Run(name, func(t *testing.T) {
			opts, _, err := storageFlags("test-injected-codec", false)
			if err != nil {
				t.Fatal(err)
			}
			invalidate(opts)
			injected := &injectedTestCodec{}
			if storage, err := openStorageWithCodec(opts, injected, injected.close); err == nil {
				_ = storage.Close()
				t.Fatal("invalid storage configuration accepted")
			}
			if got := injected.closes.Load(); got != 1 {
				t.Fatalf("codec close count=%d after initialization failure; want 1", got)
			}
		})
	}
}

func TestComputeFlagValidation(t *testing.T) {
	options := compressionOptions(t, true)
	options.workerMode = "external"
	if err := options.validate(true); err == nil {
		t.Fatal("external codec accepted missing worker socket")
	}
	options = compressionOptions(t, false)
	options.networkMiB = -1
	if err := options.validate(false); err == nil {
		t.Fatal("negative network estimate accepted")
	}
	options = compressionOptions(t, false)
	options.queue = 4097
	if err := options.validate(false); err == nil {
		t.Fatal("unbounded queue accepted")
	}
	_, _, err := newMetaCompression(nil, nil, &mountOptions{codecName: "fpga-auto"}, compressionOptions(t, false))
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("ambiguous fallback algorithm: %v", err)
	}
}
