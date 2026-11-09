package clusterauth

import (
	"context"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestAuthNamespaceScopeOverRealRPC(t *testing.T) {
	cfg := testConfig(t)
	cfg.Identity.MultiUser = true
	cfg.Identity.Namespaces = map[string]string{"": "", "team-a": "opaque-a", "team-b": "opaque-b"}
	writer := cfg.Identity.Identities["client-ak"]
	writer.NamespaceID = "opaque-a"
	cfg.Identity.Identities["client-ak"] = writer
	cfg.Identity.Identities["second-ak"] = writer
	reader := writer
	reader.Principal, reader.Roles = "reader", []string{"reader"}
	cfg.Identity.Identities["reader-ak"] = reader
	other := writer
	other.NamespaceID = "opaque-b"
	cfg.Identity.Identities["other-ak"] = other
	_, h := testServer(t, cfg)
	c := testClient(t, cfg, h.URL, "meta-ak")
	identity, err := c.Lookup("second-ak", "")
	if err != nil || identity.NamespaceID != "opaque-a" {
		t.Fatalf("lookup lost namespace: %+v %v", identity, err)
	}
	grant := testGrant()
	grant.NamespaceID, grant.VolumeID = "opaque-a", "volume-a"
	validator, err := cfg.Identity.Authority()
	if err != nil {
		t.Fatal(err)
	}
	for _, origin := range []string{"client-ak", "second-ak", "meta-a"} {
		creds, err := c.Issue(context.Background(), origin, grant)
		if err != nil {
			t.Fatalf("origin %s: %v", origin, err)
		}
		claims, _, err := validator.VerifyCredentials(creds.AccessKeyID, creds.SecurityToken, grant.TargetNodeID)
		expectedVersion := cluster.NamespaceTokenVersion
		if origin != "meta-a" {
			expectedVersion = cluster.CredentialTokenVersion
		}
		if err != nil || claims.Grant.NamespaceID != grant.NamespaceID || claims.Grant.VolumeID != grant.VolumeID || claims.Version != expectedVersion {
			t.Fatalf("scope altered during signing: %+v %v", claims, err)
		}
	}
	for _, origin := range []string{"writer", "reader", "other-ak", "reader-ak", "missing"} {
		if _, err := c.Issue(context.Background(), origin, grant); err == nil {
			t.Fatalf("unsafe origin %s accepted", origin)
		}
	}
	grant.Operation = "read"
	if _, err := c.Issue(context.Background(), "reader-ak", grant); err != nil {
		t.Fatal("reader own namespace read rejected", err)
	}
	grant.NamespaceID = "unknown"
	if _, err := c.Issue(context.Background(), "meta-a", grant); err == nil {
		t.Fatal("Meta issued for a namespace absent from Auth catalog")
	}
}
