package auth

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationAuthorityMethodsUseAuthenticatedAdminRole(t *testing.T) {
	cfg := adminConfig(t)
	cfg.Other = func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
		return map[string]string{"ok": "migration-admin"}, nil
	}
	_, endpoint := testServer(t, cfg)
	dial := func(accessKey string) *cluster.RPCClient {
		identity := cfg.Identity.Identities[accessKey]
		client, err := cluster.DialRPC(context.Background(), endpoint.URL+ControlPath, cluster.RPCClientConfig{
			ClusterID: cfg.Identity.ClusterID, NodeID: NodeID,
			AccessKeyID: accessKey, SecretAccessKey: identity.SecretAccessKey,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	admin, client, meta := dial("admin-ak"), dial("client-ak"), dial("meta-ak")
	var result map[string]string
	if err := admin.Call(context.Background(), cm.MethodMigrationStatus, struct{}{}, &result); err != nil || result["ok"] != "migration-admin" {
		t.Fatalf("admin migration call result=%v err=%v", result, err)
	}
	for _, caller := range []*cluster.RPCClient{client, meta} {
		var rpcErr *cluster.RPCError
		if err := caller.Call(context.Background(), cm.MethodMigrationStatus, struct{}{}, &result); !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodePermissionDenied {
			t.Fatalf("non-admin migration call err=%v", err)
		}
	}
}
