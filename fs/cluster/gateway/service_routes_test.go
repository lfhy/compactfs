package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func TestPhysicalServiceRoutesReachOwnerAndFollower(t *testing.T) {
	var leaked atomic.Bool
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(KeyHeader) != "" || r.Header.Get(ForwardSignatureHeader) != "" || r.Header.Get(ForwardTimeHeader) != "" {
			leaked.Store(true)
		}
		_, _ = io.WriteString(w, r.URL.Path)
	}))
	defer backend.Close()
	a, as := testGateway(t, func(c *Config) { c.Key = "shared-mesh" })
	b, bs := testGateway(t, func(c *Config) { c.Key = "shared-mesh"; c.Region = "west" })
	// The ingress gateway cannot dial the service's private endpoint. Only the
	// owner gateway can reach it, as on separate private networks behind NAT.
	private, _ := url.Parse(backend.URL)
	var privateDials atomic.Int64
	a.transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == private.Host {
			privateDials.Add(1)
			return nil, errors.New("private endpoint unreachable from ingress")
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	if err := a.Join(context.Background(), bs.URL); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"meta", "auth", "data", "compute"} {
		role := ""
		if authorityKind(kind) {
			role = "follower"
		}
		if _, err := b.Register(Registration{ID: kind + "-b", Kind: kind, Role: role, Term: 2, ClusterID: "cluster", Endpoint: backend.URL}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool { return len(a.State().Services) == 4 })
	for _, kind := range []string{"meta", "auth", "data", "compute"} {
		base, err := ServiceEndpoint(as.URL, kind, kind+"-b")
		if err != nil {
			t.Fatal(err)
		}
		if status, body := responseBody(t, base+"/v1/target"); status != 200 || body != "/v1/target" {
			t.Fatalf("physical %s: %d %q", kind, status, body)
		}
	}
	if privateDials.Load() != 0 || leaked.Load() {
		t.Fatal("ingress dialed a private endpoint or leaked forwarding credentials")
	}
	if status, _ := responseBody(t, as.URL+"/v1/auth/control"); status != 503 {
		t.Fatal("default Auth route reached follower")
	}
	if status, _ := responseBody(t, as.URL+"/v1/control"); status != 503 {
		t.Fatal("default Meta route reached follower")
	}
	for _, service := range a.State().Services {
		if service.Region != "west" {
			t.Fatal("owner region inheritance lost during gossip")
		}
	}
}

func TestMeshForwardingSignatureRejectsTamperingAndExpiredHop(t *testing.T) {
	g, server := testGateway(t, func(c *Config) { c.Key = "shared-mesh" })
	request := httptest.NewRequest(http.MethodPost, server.URL+"/v1/control?x=1", nil)
	request.Header.Set(HopHeader, "http://127.0.0.1:40101")
	request.Header.Set(ForwardTimeHeader, "1")
	request.Header.Set(ForwardSignatureHeader, forwardMAC(g.cfg.Key, g.cfg.Advertise, request))
	if err := g.verifyForward(request); err == nil {
		t.Fatal("expired hop accepted")
	}
	// Valid signature and bounded time; changing method/path/query/destination
	// or hop chain invalidates it without consuming the bulk body.
	request.Header.Set(ForwardTimeHeader, strconv.FormatInt(time.Now().Unix(), 10))
	request.Header.Set(ForwardSignatureHeader, forwardMAC(g.cfg.Key, g.cfg.Advertise, request))
	if err := g.verifyForward(request); err != nil {
		t.Fatal(err)
	}
	request.URL.RawQuery = "x=2"
	if err := g.verifyForward(request); err == nil {
		t.Fatal("tampered route accepted")
	}
	response := httptest.NewRecorder()
	g.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("unsigned forwarding status=%d", response.Code)
	}
}

func TestSignedDataStreamsAcrossGatewaysWithoutPublicDataPort(t *testing.T) {
	keys := cluster.NodeKeys{TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "cluster", Incarnation: "generation", AuthEpoch: 1, Nodes: map[string]cluster.NodeKeys{"data-b": keys}})
	if err != nil {
		t.Fatal(err)
	}
	disk, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	service, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: "data-b", StorageIncarnation: "disk-b", Backend: disk, StagingDir: t.TempDir(),
		Authorize: func(r *http.Request, op clusterdata.Operation, transfer clusterdata.Transfer) error {
			_, err := authority.VerifyRequest(r, transfer.NodeID, string(op), clusterdata.TransferObject(transfer))
			return err
		},
		SignReceipt: func(receipt clusterdata.Receipt) (string, error) {
			return cluster.SignReceipt(keys.ReceiptKey, clusterdata.ReceiptBytes(receipt)), nil
		},
		SignResponse: func(r *http.Request, op clusterdata.Operation, transfer clusterdata.Transfer, header http.Header) error {
			_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), transfer.NodeID)
			if err != nil {
				return err
			}
			header.Set(clusterdata.ResponseSignatureHeader, cluster.SignResponseProof(secret, clusterdata.ResponseProof(r, op, transfer, header, http.StatusOK)))
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	httpData := httptest.NewServer(service)
	defer httpData.Close()
	defer service.Close()
	ingress, public := testGateway(t, func(c *Config) { c.Key = "mesh" })
	owner, ownerHTTP := testGateway(t, func(c *Config) { c.Key = "mesh" })
	if err := ingress.Join(context.Background(), ownerHTTP.URL); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Register(Registration{ID: "data-b", Kind: "data", ClusterID: "cluster", Endpoint: httpData.URL}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(ingress.State().Services) == 1 })
	payload := bytes.Repeat([]byte("stream-integrity"), 1<<17)
	descriptor, err := clusterdata.NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	transfer := clusterdata.Transfer{NodeID: "data-b", StorageIncarnation: "disk-b", Descriptor: descriptor, UploadID: "upload", AttemptID: "attempt"}
	base, err := ServiceEndpoint(public.URL, "data", "data-b")
	if err != nil {
		t.Fatal(err)
	}
	node := clusterdata.Node{NodeID: "data-b", Endpoints: []string{base}}
	for _, operation := range []clusterdata.Operation{clusterdata.Write, clusterdata.Read} {
		credentials, err := authority.Issue("writer", cluster.Grant{TargetNodeID: transfer.NodeID, Operation: string(operation), PlanID: "plan", UploadID: transfer.UploadID, AttemptID: transfer.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(transfer)}, Expires: time.Now().Add(time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		client, err := clusterdata.NewClient(clusterdata.ClientConfig{
			Authorize: func(r *http.Request, op clusterdata.Operation, transfer clusterdata.Transfer) error {
				return cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: transfer.NodeID, Operation: string(op), Object: clusterdata.TransferObject(transfer), RequestID: "request"})
			},
			VerifyResponse: func(r *http.Response, op clusterdata.Operation, transfer clusterdata.Transfer) error {
				return clusterdata.VerifyResponse(credentials.SecretAccessKey, r, op, transfer)
			},
			VerifyReceipt: func(receipt clusterdata.Receipt) error {
				return cluster.VerifyReceipt(keys.ReceiptKey, clusterdata.ReceiptBytes(receipt), receipt.Signature)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if operation == clusterdata.Write {
			_, err = client.Put(context.Background(), node, transfer, bytes.NewReader(payload))
		} else {
			var got []byte
			got, err = client.Get(context.Background(), node, transfer)
			if err == nil && !bytes.Equal(got, payload) {
				t.Fatal("stream checksum/readback mismatch")
			}
		}
		client.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestPhysicalFollowerRPCPreservesEndToEndHMAC(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "cluster", NodeID: "meta", Keys: map[string]cluster.Identity{"replica-a": {Principal: "meta-a", SecretAccessKey: secret, Roles: []string{"meta"}}}, Handler: func(_ context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if principal.ID != "meta-a" || method != "authority.raft" {
			return nil, cluster.Error(cluster.CodePermissionDenied, "replica identity required")
		}
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, err
		}
		return value, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(rpc)
	defer service.Close()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = rpc.Close(ctx)
	}()
	ingress, public := testGateway(t, func(c *Config) { c.Key = "mesh" })
	owner, ownerHTTP := testGateway(t, func(c *Config) { c.Key = "mesh" })
	if err := ingress.Join(context.Background(), ownerHTTP.URL); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Register(Registration{ID: "meta-b", Kind: "meta", Role: "follower", Term: 2, ClusterID: "cluster", Endpoint: service.URL}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(ingress.State().Services) == 1 })
	base, err := ServiceEndpoint(public.URL, "meta", "meta-b")
	if err != nil {
		t.Fatal(err)
	}
	client, err := cluster.DialRPC(context.Background(), base+"/v1/control", cluster.RPCClientConfig{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "replica-a", SecretAccessKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var got string
	if err := client.Call(context.Background(), "authority.raft", "authenticated replication", &got); err != nil || got != "authenticated replication" {
		t.Fatalf("RPC across owners: %q %v", got, err)
	}
}

func TestPhysicalRouteLoopRemainsBoundedWithSignedHops(t *testing.T) {
	a, as := testGateway(t, func(c *Config) { c.Key = "mesh" })
	b, bs := testGateway(t, func(c *Config) { c.Key = "mesh" })
	// Conflicting ownership can be transiently observed while a service moves
	// between gateways. Its body must not be resent after entering the cycle.
	service := Service{ID: "data", Kind: "data", ClusterID: "cluster", Endpoint: "http://127.0.0.1:1", Version: 1, Expires: time.Now().Add(time.Second)}
	a.mu.Lock()
	service.Owner = bs.URL
	a.services[serviceKey(service.Kind, service.ID)] = service
	a.mu.Unlock()
	b.mu.Lock()
	service.Owner = as.URL
	b.services[serviceKey(service.Kind, service.ID)] = service
	b.mu.Unlock()
	endpoint, err := ServiceEndpoint(as.URL, "data", "data")
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := responseBody(t, endpoint+"/v1/data/object"); status != http.StatusLoopDetected {
		t.Fatalf("loop status=%d", status)
	}
}
