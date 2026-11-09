package clusterauth

import (
	"context"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestOnlyAdminCanStageAdminKeyOutsideDisabledUserScope(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	server, http := testServer(t, cfg)
	admin := testClient(t, cfg, http.URL, "admin-ak")
	meta := testClient(t, cfg, http.URL, "meta-ak")
	if _, err := meta.CreateKey(ctx, KeyRequest{Principal: "forged-admin", Roles: []string{"admin"}}); err == nil {
		t.Fatal("meta created an administrator")
	}
	namespace, err := admin.CreateNamespace(ctx, NamespacePolicy{Name: "users"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = admin.CreateKey(ctx, KeyRequest{Principal: "scoped-admin", NamespaceID: namespace.ID, Roles: []string{"admin"}}); err == nil {
		t.Fatal("admin key accepted a user namespace scope")
	}
	if err = admin.DisableNamespace(ctx, ""); err != nil {
		t.Fatal(err)
	}
	staged, err := admin.CreateKey(ctx, KeyRequest{Principal: "replacement-admin", Roles: []string{"admin"}})
	if err != nil {
		t.Fatal("disabled user default scope blocked control recovery", err)
	}
	second, err := NewClient(ClientConfig{Endpoint: http.URL, Epoch: cfg.Identity.AuthEpoch, Incarnation: cfg.Identity.Incarnation, RPC: cluster.RPCClientConfig{ClusterID: cfg.Identity.ClusterID, AccessKeyID: staged.AccessKeyID, SecretAccessKey: staged.SecretAccessKey}})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if _, err = second.Catalog(ctx); err != nil {
		t.Fatal("staged admin is not usable", err)
	}
	if err = second.DisableKey(ctx, "admin-ak"); err != nil {
		t.Fatal(err)
	}
	if _, err = admin.Catalog(ctx); err == nil {
		t.Fatal("old admin session survived rotation")
	}
	if _, err = server.Lookup(staged.AccessKeyID, ""); err != nil {
		t.Fatal(err)
	}
}
