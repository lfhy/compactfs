package server

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	compute "github.com/lfhy/compactfs/codec/cluster"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestNamespaceConfigurationCannotHidePersistedUsers(t *testing.T) {
	ctx := context.Background()
	engine := meta.NewMemoryEngine()
	defer engine.Close()
	cfg := cluster.Config{MultiUser: true, Namespaces: map[string]string{"": "", "team-a": "opaque-a"}}
	if err := ensureConfiguredNamespaces(ctx, engine, cfg); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []cluster.Config{
		{},
		{MultiUser: true, Namespaces: map[string]string{"": ""}},
		{MultiUser: true, Namespaces: map[string]string{"": "", "team-a": "replacement-a"}},
	} {
		if err := ensureConfiguredNamespaces(ctx, engine, bad); err == nil {
			t.Fatal("missing or reassigned persisted namespace accepted")
		}
	}
	cfg.Namespaces["team-b"] = "opaque-b"
	if err := ensureConfiguredNamespaces(ctx, engine, cfg); err != nil {
		t.Fatal(err)
	}
	names, err := meta.ReadNamespaces(ctx, engine)
	if err != nil || len(names) != 3 || names["team-a"] != "opaque-a" || names["team-b"] != "opaque-b" {
		t.Fatalf("catalog lost stable identities: %v %v", names, err)
	}
}

func TestMultiUserRegistryRejectsPreScopeNodes(t *testing.T) {
	registry, err := cluster.NewRegistry(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	handler := namespaceRegistry(cluster.Config{MultiUser: true}, registry.Handle)
	node := cluster.NodeRegistration{NodeID: "data-a", StorageIncarnation: "disk-a", Endpoints: []string{"http://127.0.0.1:7411"}, Capabilities: []string{"storage"}}
	p := cluster.Principal{ID: node.NodeID, Roles: []string{"node"}}
	raw, _ := json.Marshal(node)
	if _, err := handler(context.Background(), p, "node.register", raw); err == nil {
		t.Fatal("old data protocol admitted")
	}
	if len(registry.Nodes()) != 0 {
		t.Fatal("rejected node published")
	}
	node.Capabilities = append(node.Capabilities, namespaceCapability)
	raw, _ = json.Marshal(node)
	if _, err := handler(context.Background(), p, "node.register", raw); err != nil {
		t.Fatal(err)
	}
}

func TestValidSignaturesCannotCrossDataOrComputeNamespaces(t *testing.T) {
	keys := cluster.NodeKeys{TokenKey: "01234567890123456789012345678901", SecretKey: "11234567890123456789012345678901", ReceiptKey: "21234567890123456789012345678901"}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "isolation", Incarnation: "generation", Nodes: map[string]cluster.NodeKeys{"node": keys}})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("same immutable bytes")
	descriptor, err := clusterdata.NewScopedDescriptor("namespace-b", chunk.Hash(data), int64(len(data)), "raw", data)
	if err != nil {
		t.Fatal(err)
	}
	transfer := clusterdata.Transfer{NodeID: "node", StorageIncarnation: "disk", Descriptor: descriptor}
	object := clusterdata.TransferObject(transfer)
	grant := cluster.Grant{NamespaceID: "namespace-a", TargetNodeID: "node", StorageIncarnation: "disk", Operation: "read", PlanID: "plan", Objects: []cluster.ObjectScope{object}, Expires: time.Now().Add(time.Minute)}
	credentials, err := authority.Issue("meta", grant)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1/v1/data/"+descriptor.ObjectID, nil)
	if err := cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: "node", Operation: "read", Object: object, RequestID: "request"}); err != nil {
		t.Fatal(err)
	}
	if _, err := authority.VerifyRequest(r, "node", "read", object); err != nil {
		t.Fatalf("test request should have valid signature: %v", err)
	}
	if err := verifyDataRequest(authority, r, clusterdata.Read, transfer); err == nil {
		t.Fatal("valid signature allowed another namespace's descriptor")
	}
	job := compute.Job{Version: 2, NamespaceID: "namespace-b", Operation: compute.EncodeOperation, NodeID: "node", StorageIncarnation: "disk", RequestID: "compute-plan", Algorithm: "gzip", RawHash: chunk.Hash(data), RawSize: int64(len(data))}
	grant.Operation, grant.PlanID, grant.Objects = compute.EncodeOperation, job.RequestID, []cluster.ObjectScope{computeObject(job)}
	credentials, err = authority.Issue("meta", grant)
	if err != nil {
		t.Fatal(err)
	}
	r, _ = http.NewRequest(http.MethodPost, "http://127.0.0.1/v1/compute/encode", nil)
	if err := signComputeRequest(r, job, credentials); err != nil {
		t.Fatal(err)
	}
	if err := verifyComputeRequest(authority, r, job); err == nil {
		t.Fatal("valid signature allowed another namespace's compute job")
	}
}
