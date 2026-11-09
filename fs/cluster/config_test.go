package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func scopedConfig() Config {
	return Config{Version: ProtocolVersion, Role: "meta", ClusterID: "cluster", Incarnation: "one", MetaNodeID: "meta", NodeID: "meta", MetaServer: "http://localhost:7410", AuthEpoch: 1,
		MultiUser: true, Namespaces: map[string]string{"": "", "team-a": "opaque-a", "team-b": "opaque-b"},
		Identities: map[string]Identity{
			"writer-a": {Principal: "same-user", NamespaceID: "opaque-a", SecretAccessKey: testSecret, Roles: []string{"client"}},
			"reader-a": {Principal: "read-user", NamespaceID: "opaque-a", SecretAccessKey: testSecret, Roles: []string{"reader"}},
			"writer-b": {Principal: "same-user", NamespaceID: "opaque-b", SecretAccessKey: testSecret, Roles: []string{"client"}},
			"service":  {Principal: "meta", SecretAccessKey: testSecret, Roles: []string{"meta"}},
		}, NodeKeys: map[string]NodeKeys{"data-a": {strings.Repeat("t", 32), strings.Repeat("s", 32), strings.Repeat("r", 32)}}}
}

func TestNamespaceCatalogAndRoleValidation(t *testing.T) {
	cfg := scopedConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "root"} {
		if id, err := cfg.ResolveNamespace(name); err != nil || id != "" {
			t.Fatalf("default alias %q: %q %v", name, id, err)
		}
	}
	if id, err := cfg.ResolveNamespace("team-a"); err != nil || id != "opaque-a" {
		t.Fatalf("named namespace: %q %v", id, err)
	}
	if !reflect.DeepEqual(cfg.NamespaceIDs(), []string{"", "opaque-a", "opaque-b"}) {
		t.Fatal("unstable or incomplete ID view", cfg.NamespaceIDs())
	}
	for name, mutate := range map[string]func(*Config){
		"missing default": func(c *Config) { delete(c.Namespaces, "") },
		"root elevated":   func(c *Config) { c.Namespaces["root"] = "opaque-a" },
		"duplicate IDs":   func(c *Config) { c.Namespaces["team-b"] = "opaque-a" },
		"path as name":    func(c *Config) { c.Namespaces["../other"] = "opaque-c" },
		"path as ID":      func(c *Config) { c.Namespaces["other"] = "../other" },
		"missing user scope": func(c *Config) {
			id := c.Identities["writer-a"]
			id.NamespaceID = "unknown"
			c.Identities["writer-a"] = id
		},
		"scoped service": func(c *Config) {
			id := c.Identities["service"]
			id.NamespaceID = "opaque-a"
			c.Identities["service"] = id
		},
		"mixed privilege": func(c *Config) {
			id := c.Identities["writer-a"]
			id.Roles = append(id.Roles, "meta")
			c.Identities["writer-a"] = id
		},
		"disabled multiuser": func(c *Config) { c.MultiUser = false },
	} {
		t.Run(name, func(t *testing.T) {
			c := scopedConfig()
			mutate(&c)
			if err := c.Validate(); err == nil {
				t.Fatal("unsafe namespace configuration accepted")
			}
		})
	}
}

func TestGrantOriginAKNamespaceAndRoles(t *testing.T) {
	cfg := scopedConfig()
	g := testGrant()
	g.NamespaceID, g.VolumeID = "opaque-a", "volume-a"
	for _, operation := range []string{"read", "file.read", "write", "file.write", "compute:encode", "stat"} {
		g.Operation = operation
		if id, err := cfg.AuthorizeGrant("writer-a", g); err != nil || id.NamespaceID != "opaque-a" {
			t.Fatalf("writer own scope %s: %+v %v", operation, id, err)
		}
		if _, err := cfg.AuthorizeGrant("reader-a", g); (err == nil) != (operation == "read" || operation == "file.read") {
			t.Fatalf("reader operation %s: %v", operation, err)
		}
	}
	for _, origin := range []string{"same-user", "read-user", "missing", "writer-b"} {
		if _, err := cfg.AuthorizeGrant(origin, g); err == nil {
			t.Fatalf("ambiguous/unscoped/cross-namespace origin accepted: %s", origin)
		}
	}
	if _, err := cfg.AuthorizeGrant("meta", g); err != nil {
		t.Fatal("explicit background Meta scope rejected", err)
	}
	// A user named like the Meta service must not acquire its service grant.
	id := cfg.Identities["writer-a"]
	id.Principal = "meta"
	cfg.Identities["writer-a"] = id
	if _, err := cfg.AuthorizeGrant("meta", g); err == nil {
		t.Fatal("ambiguous user/service name accepted")
	}
	id.Expires = time.Now().Add(-time.Second)
	cfg.Identities["writer-a"] = id
	if _, err := cfg.AuthorizeGrant("writer-a", g); err == nil {
		t.Fatal("expired originating AK accepted")
	}
	legacy := Config{Identities: map[string]Identity{"one": {Principal: "alice", Roles: []string{"client"}}}}
	g.NamespaceID = ""
	if _, err := legacy.AuthorizeGrant("alice", g); err != nil {
		t.Fatal("unique legacy principal rejected", err)
	}
	legacy.Identities["two"] = legacy.Identities["one"]
	if _, err := legacy.AuthorizeGrant("alice", g); err == nil {
		t.Fatal("ambiguous legacy principal accepted")
	}
}

func TestNamespaceCatalogBoundIncludesDefault(t *testing.T) {
	cfg := scopedConfig()
	for index := 0; index < 62; index++ {
		cfg.Namespaces[fmt.Sprintf("tenant-%d", index)] = fmt.Sprintf("opaque-tenant-%d", index)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("catalog with more than64 namespaces accepted")
	}
	delete(cfg.Namespaces, "tenant-61")
	if err := cfg.Validate(); err != nil {
		t.Fatal("64-namespace catalog rejected", err)
	}
}

func TestRPCPrincipalNamespaceComesFromAuthenticatedIdentity(t *testing.T) {
	rpc, err := NewRPCServer(RPCServerConfig{ClusterID: "cluster", NodeID: "meta", Keys: scopedConfig().Identities, Handler: func(_ context.Context, p Principal, _ string, _ json.RawMessage) (any, error) {
		return p, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close(context.Background())
	h := httptest.NewServer(rpc)
	defer h.Close()
	c, err := DialRPC(context.Background(), h.URL, RPCClientConfig{ClusterID: "cluster", NodeID: "meta", AccessKeyID: "writer-a", SecretAccessKey: testSecret})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var got Principal
	if err := c.Call(context.Background(), "whoami", map[string]string{"namespace_id": "opaque-b"}, &got); err != nil || got.NamespaceID != "opaque-a" || got.AccessKeyID != "writer-a" {
		t.Fatalf("authenticated scope: %+v %v", got, err)
	}
}
