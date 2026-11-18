package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type grantPlanAccess struct{ core.Access }

func (grantPlanAccess) VolumeID() string { return "volume-id" }
func (grantPlanAccess) ChunkSize() int   { return 4 << 20 }

type readGrantFixture struct {
	server    *Server
	entry     meta.Entry
	principal cluster.Principal
	issued    atomic.Int64
	latency   time.Duration
	failAt    int64
}

func newReadGrantFixture(t testing.TB, count int) *readGrantFixture {
	t.Helper()
	keys := make(map[string]cluster.NodeKeys)
	var members []clusterstore.Member
	for i := range 3 {
		id := fmt.Sprintf("data-%d", i)
		keys[id] = cluster.NodeKeys{TokenKey: strings.Repeat(fmt.Sprintf("%dt", i), 32), SecretKey: strings.Repeat(fmt.Sprintf("%ds", i), 32), ReceiptKey: strings.Repeat(fmt.Sprintf("%dr", i), 32)}
		region := "remote"
		if i == 2 {
			region = "local"
		}
		members = append(members, clusterstore.Member{NodeID: id, Region: region, StorageIncarnation: "disk", Healthy: true, Endpoints: []string{"http://127.0.0.1:1"}})
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "batch-plan", Incarnation: "incarnation", Nodes: keys})
	if err != nil {
		t.Fatal(err)
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	store, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(t.TempDir(), "placement.db"), Region: "local", Nodes: func() []clusterstore.Member { return members }, Client: client})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scoped, err := store.Scope("tenant")
	if err != nil {
		t.Fatal(err)
	}
	var raw []byte
	var refs []chunk.Ref
	for i := range count {
		data := []byte(fmt.Sprintf("unique leaf %06d", i))
		raw = append(raw, data...)
		descriptor, err := clusterdata.NewScopedDescriptor("tenant", chunk.Hash(data), int64(len(data)), "raw", data)
		if err != nil {
			t.Fatal(err)
		}
		logical, _ := chunk.Key(descriptor.RawHash)
		plan, err := scoped.Prepare(context.Background(), logical, descriptor)
		if err != nil {
			t.Fatal(err)
		}
		receipts := make([]clusterdata.Receipt, len(plan.Record.Replicas))
		for i, replica := range plan.Record.Replicas {
			receipts[i] = clusterdata.Receipt{Transfer: clusterdata.Transfer{Descriptor: descriptor, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation, UploadID: plan.UploadID, AttemptID: plan.AttemptID}, DurableAt: time.Now()}
		}
		record, err := scoped.Publish(context.Background(), plan, receipts)
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, record.Reference())
	}
	ref, err := chunk.ManifestReference(chunk.Hash(raw), int64(len(raw)), refs)
	if err != nil {
		t.Fatal(err)
	}
	f := &readGrantFixture{entry: meta.Entry{Inode: 7, Size: int64(len(raw)), Chunks: []chunk.Ref{ref}}, principal: cluster.Principal{ID: "shared-user", AccessKeyID: "user-ak", NamespaceID: "tenant", Roles: []string{"client"}}}
	f.server = &Server{cfg: ServerConfig{NamespaceID: "tenant", FileSystem: grantPlanAccess{}, Store: scoped, Authority: authority, MaxIO: 4 << 20, PlanTTL: 30 * time.Second}}
	f.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		call := f.issued.Add(1)
		if principal != f.principal.AccessKeyID {
			return cluster.Credentials{}, errors.New("wrong credential origin")
		}
		if f.latency > 0 {
			timer := time.NewTimer(f.latency)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return cluster.Credentials{}, ctx.Err()
			}
		}
		if call == f.failAt {
			return cluster.Credentials{}, errors.New("Auth unavailable")
		}
		grant.OriginAccessKeyID, grant.CredentialRevision = principal, 7
		return authority.Issue(f.principal.ID, grant)
	}
	return f
}

func (f *readGrantFixture) plan(format int) (directPlan, error) {
	return f.server.makeDirectPlan(context.Background(), f.principal, request{Offset: 0, Size: f.entry.Size, GrantFormat: format}, nil, f.entry, false)
}

func verifyReadGrant(t testing.TB, f *readGrantFixture, plan directPlan, grant dataGrant, objects int) {
	t.Helper()
	claims, _, err := f.server.cfg.Authority.VerifyCredentials(grant.Credentials.AccessKeyID, grant.Credentials.SecurityToken, grant.Node.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	g := claims.Grant
	if len(g.Objects) != objects || g.NamespaceID != "tenant" || g.VolumeID != "volume-id" || g.PlanID != plan.Version || !g.Expires.Equal(plan.Expires) || g.StorageIncarnation != grant.Transfer.StorageIncarnation || g.OriginAccessKeyID != "user-ak" || g.CredentialRevision != 7 || g.UploadID != "" || g.AttemptID != "" {
		t.Fatalf("batched grant lost exact scope: %+v", g)
	}
	request := httptest.NewRequest("GET", "/object", nil)
	object := clusterdata.TransferObject(grant.Transfer)
	if err = cluster.SignRequest(request, grant.Credentials, cluster.RequestScope{TargetNodeID: grant.Node.NodeID, Operation: "read", Object: object, RequestID: "request"}); err != nil {
		t.Fatal(err)
	}
	if _, err = f.server.cfg.Authority.VerifyRequest(request, grant.Node.NodeID, "read", object); err != nil {
		t.Fatal("exact member of batch rejected:", err)
	}
	object.ID = "ungranted-object"
	if err = cluster.SignRequest(request, grant.Credentials, cluster.RequestScope{TargetNodeID: grant.Node.NodeID, Operation: "read", Object: object, RequestID: "request"}); err != nil {
		t.Fatal(err)
	}
	if _, err = f.server.cfg.Authority.VerifyRequest(request, grant.Node.NodeID, "read", object); err == nil {
		t.Fatal("batch granted an unrelated object")
	}
}

func TestDirectReadGrantsBatch128LeavesAndBoundActualWire(t *testing.T) {
	f := newReadGrantFixture(t, 128)
	plan, err := f.plan(directGrantFormat)
	if err != nil {
		t.Fatal(err)
	}
	if f.issued.Load() != 3 || len(plan.Leaves) != 128 {
		t.Fatalf("read plan did not batch RF3: issue=%d leaves=%d", f.issued.Load(), len(plan.Leaves))
	}
	for _, grants := range plan.Leaves {
		if len(grants) != 3 {
			t.Fatal("lost readable replica")
		}
		if grants[0].Node.NodeID != "data-2" {
			t.Fatal("batched Auth signing lost the local-region read preference")
		}
		for _, grant := range grants {
			verifyReadGrant(t, f, plan, grant, 128)
		}
	}
	body, err := json.Marshal(reply{Direct: &plan})
	if err != nil {
		t.Fatal(err)
	}
	if len(body) >= controlMessageBytes {
		t.Fatalf("batched wire exceeded control frame: %d", len(body))
	}
	t.Logf("128 leaves/RF3: %d Auth issues, %d control bytes", f.issued.Load(), len(body))
	var decoded reply
	if err = json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Direct == nil || len(decoded.Direct.Leaves) != len(plan.Leaves) {
		t.Fatal("wire dictionary lost leaves")
	}
	for hash, expected := range plan.Leaves {
		actual := decoded.Direct.Leaves[hash]
		if len(actual) != len(expected) {
			t.Fatal("wire dictionary lost replicas")
		}
		for i, grant := range actual {
			want := expected[i]
			if !reflect.DeepEqual(grant.Node, want.Node) || grant.Transfer != want.Transfer || grant.Credentials.AccessKeyID != want.Credentials.AccessKeyID || grant.Credentials.SecretAccessKey != want.Credentials.SecretAccessKey || grant.Credentials.SecurityToken != want.Credentials.SecurityToken || !grant.Credentials.Expiration.Equal(want.Credentials.Expiration) {
				t.Fatal("wire dictionary changed exact leaf credentials")
			}
			verifyReadGrant(t, f, *decoded.Direct, grant, 128)
		}
	}
	var packed struct {
		Direct struct {
			Credentials []cluster.Credentials `json:"credentials"`
		} `json:"direct"`
	}
	if err = json.Unmarshal(body, &packed); err != nil || len(packed.Direct.Credentials) != 3 {
		t.Fatalf("credentials repeated on wire: %d %v", len(packed.Direct.Credentials), err)
	}
}

func TestDirectReadGrantsPageAt256AndFailWithoutPartialPlan(t *testing.T) {
	f := newReadGrantFixture(t, 257)
	plan, err := f.plan(directGrantFormat)
	if err != nil {
		t.Fatal(err)
	}
	if f.issued.Load() != 6 {
		t.Fatalf("257 objects/RF3 issued %d tokens", f.issued.Load())
	}
	counts := map[int]int{}
	seen := map[string]bool{}
	for _, grants := range plan.Leaves {
		for _, grant := range grants {
			if seen[grant.Credentials.AccessKeyID] {
				continue
			}
			seen[grant.Credentials.AccessKeyID] = true
			claims, _, err := f.server.cfg.Authority.VerifyCredentials(grant.Credentials.AccessKeyID, grant.Credentials.SecurityToken, grant.Node.NodeID)
			if err != nil {
				t.Fatal(err)
			}
			counts[len(claims.Grant.Objects)]++
		}
	}
	if counts[256] != 3 || counts[1] != 3 {
		t.Fatalf("invalid bounded pages: %+v", counts)
	}
	f.issued.Store(0)
	f.failAt = 2
	partial, err := f.plan(directGrantFormat)
	if err == nil || !reflect.DeepEqual(partial, directPlan{}) {
		t.Fatalf("Auth failure leaked a partial read plan: %+v %v", partial, err)
	}
}

func TestBatched128LeafPlanCrossesRealControlConnection(t *testing.T) {
	f := newReadGrantFixture(t, 128)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "batch-plan", NodeID: "meta", MaxMessageBytes: controlMessageBytes, Keys: map[string]cluster.Identity{"user-ak": {Principal: f.principal.ID, NamespaceID: "tenant", SecretAccessKey: integrationSecret, Roles: []string{"client"}}}, Handler: func(ctx context.Context, p cluster.Principal, _ string, body json.RawMessage) (any, error) {
		var q request
		if err := json.Unmarshal(body, &q); err != nil {
			return nil, err
		}
		plan, err := f.server.makeDirectPlan(ctx, p, q, nil, f.entry, false)
		if err != nil {
			return nil, err
		}
		return reply{Direct: &plan}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(rpc)
	defer h.Close()
	defer rpc.Close(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := cluster.DialRPC(ctx, h.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: "batch-plan", NodeID: "meta", MaxMessageBytes: controlMessageBytes, AccessKeyID: "user-ak", SecretAccessKey: integrationSecret})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var result reply
	if err = client.Call(ctx, "direct.read", request{Size: f.entry.Size, GrantFormat: directGrantFormat}, &result); err != nil {
		t.Fatal("batched plan did not fit actual control transport:", err)
	}
	if result.Direct == nil || len(result.Direct.Leaves) != 128 || f.issued.Load() != 3 {
		t.Fatalf("control transport lost batch: issues=%d", f.issued.Load())
	}
	for _, grants := range result.Direct.Leaves {
		for _, grant := range grants {
			verifyReadGrant(t, f, *result.Direct, grant, 128)
		}
	}
}

func TestDirectGrantWirePreservesLegacyAndRejectsUnknownOrBrokenReference(t *testing.T) {
	f := newReadGrantFixture(t, 128)
	for _, format := range []int{0, 1} {
		f.issued.Store(0)
		plan, err := f.plan(format)
		if err != nil {
			t.Fatal(err)
		}
		if f.issued.Load() != 384 {
			t.Fatal("legacy inline plan received multi-object tokens")
		}
		body, err := json.Marshal(plan)
		if err != nil {
			t.Fatal(err)
		}
		var oldClient directPlanInline
		if err = json.Unmarshal(body, &oldClient); err != nil {
			t.Fatal(err)
		}
		for _, grants := range oldClient.Leaves {
			for _, grant := range grants {
				verifyReadGrant(t, f, plan, grant, 1)
			}
		}
		var newClient directPlan
		if err = json.Unmarshal(body, &newClient); err != nil || len(newClient.Leaves) != 128 {
			t.Fatal("new client rejected legacy server:", err)
		}
	}
	for _, body := range []string{
		`{"grant_format":99}`,
		`{"grant_format":2,"leaves":{"hash":[{"credential":-1}]}}`,
		`{"grant_format":2,"leaves":{"hash":[{"credential":0}]}}`,
	} {
		var p directPlan
		if json.Unmarshal([]byte(body), &p) == nil {
			t.Fatalf("invalid wire format accepted: %s", body)
		}
	}
	if _, err := f.plan(99); err == nil {
		t.Fatal("unsupported requested grant format accepted")
	}
}

func TestDirectReadBatchRejectsForeignNamespaceBeforeIssuing(t *testing.T) {
	f := newReadGrantFixture(t, 2)
	data := []byte("another namespace")
	d, err := clusterdata.NewScopedDescriptor("other", chunk.Hash(data), int64(len(data)), "raw", data)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.server.readGrants(context.Background(), f.principal, []clusterstore.Record{{Descriptor: d}}, "plan", time.Now().Add(time.Minute))
	if err == nil || f.issued.Load() != 0 {
		t.Fatal("foreign namespace was signed")
	}
}

func TestNewDirectClientReadsLegacyServerReply(t *testing.T) {
	f := newDirectFixture(t, true, "raw")
	file, err := f.client.CreateData(context.Background(), 1, "compatibility", 0600)
	if err != nil {
		t.Fatal(err)
	}
	input := bytes.Repeat([]byte("legacy reply remains readable"), 2048)
	if _, err = file.WriteAt(context.Background(), input, 0); err != nil {
		t.Fatal(err)
	}
	var requested, legacyReplies atomic.Int64
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "direct", NodeID: "meta", Keys: map[string]cluster.Identity{"writer": {Principal: "writer", SecretAccessKey: integrationSecret, Roles: []string{"client"}}}, Handler: func(ctx context.Context, p cluster.Principal, method string, body json.RawMessage) (any, error) {
		if method == "direct.read" || method == "direct.begin" {
			var q request
			if err := json.Unmarshal(body, &q); err != nil {
				return nil, err
			}
			if q.GrantFormat == directGrantFormat {
				requested.Add(1)
			}
			q.GrantFormat = 0 // Model an older server ignoring the optional field.
			body, _ = json.Marshal(q)
		}
		result, err := f.server.handle(ctx, p, method, body)
		if response, ok := result.(reply); ok && response.Direct != nil && response.Direct.GrantFormat == 0 {
			legacyReplies.Add(1)
		}
		return result, err
	}})
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(rpc)
	defer h.Close()
	defer rpc.Close(context.Background())
	client, err := Dial(context.Background(), ClientConfig{Server: h.URL, ClusterID: "direct", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	reader, err := client.OpenData(context.Background(), file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close(context.Background())
	got := make([]byte, len(input))
	if _, err = reader.ReadAt(context.Background(), got, 0); err != nil || !bytes.Equal(got, input) {
		t.Fatalf("legacy reply readback: %v", err)
	}
	if requested.Load() == 0 || legacyReplies.Load() == 0 {
		t.Fatal("compatibility test did not negotiate/fall back")
	}
}

func TestOldDirectRequestReceivesInlineSingleObjectTokens(t *testing.T) {
	f := newDirectFixture(t, true, "raw")
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "old-client", 0600)
	if err != nil {
		t.Fatal(err)
	}
	input := bytes.Repeat([]byte("old clients keep exact inline credentials"), 1024)
	if _, err = file.WriteAt(ctx, input, 0); err != nil {
		t.Fatal(err)
	}
	response, err := file.(*File).call(ctx, "direct.read", request{Offset: 0, Size: int64(len(input))})
	if err != nil {
		t.Fatal(err)
	}
	if response.Direct == nil || response.Direct.GrantFormat != 0 {
		t.Fatal("old request received an unnegotiated dictionary")
	}
	body, err := json.Marshal(response.Direct)
	if err != nil {
		t.Fatal(err)
	}
	var oldClient directPlanInline
	if err = json.Unmarshal(body, &oldClient); err != nil {
		t.Fatal(err)
	}
	for _, grants := range oldClient.Leaves {
		for _, grant := range grants {
			claims, _, err := f.server.cfg.Authority.VerifyCredentials(grant.Credentials.AccessKeyID, grant.Credentials.SecurityToken, grant.Node.NodeID)
			if err != nil || len(claims.Grant.Objects) != 1 {
				t.Fatalf("old decoder did not receive a bounded inline token: %v", err)
			}
		}
	}
	got, err := f.client.readWindow(ctx, directPlan(oldClient))
	if err != nil || !bytes.Equal(got, input) {
		t.Fatalf("old request readback failed: %v", err)
	}
}

// This controls issuer latency only. It measures local plan generation with
// warm bbolt metadata and real HMAC tokens, not network/file throughput.
func BenchmarkDirectReadPlanIssuerRTT(b *testing.B) {
	for _, format := range []int{0, directGrantFormat} {
		b.Run(fmt.Sprintf("grant_format=%d/128leaves_RF3/issuer_RTT=1ms", format), func(b *testing.B) {
			f := newReadGrantFixture(b, 128)
			f.latency = time.Millisecond
			b.ReportAllocs()
			b.ResetTimer()
			var wireBytes int
			for range b.N {
				plan, err := f.plan(format)
				if err != nil {
					b.Fatal(err)
				}
				body, err := json.Marshal(reply{Direct: &plan})
				if err != nil {
					b.Fatal(err)
				}
				wireBytes = len(body)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.issued.Load())/float64(b.N), "issues/op")
			b.ReportMetric(float64(wireBytes), "control_bytes/op")
		})
	}
}
