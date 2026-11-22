package writerlease

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestAdminHandlerOverAuthenticatedRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := openLeaseFixture(t, ctx, t.TempDir(), true)
	defer f.authority.Close()
	if _, err := f.manager.FenceAll(ctx, "rpc test activation"); err != nil {
		t.Fatal(err)
	}
	record, err := f.manager.Acquire(ctx, leaseRequest("rpc", 41, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	secret := strings.Repeat("a", 32)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "writerlease-rpc",
		NodeID:    "meta",
		Keys: map[string]cluster.Identity{
			"admin":  {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}},
			"client": {Principal: "writer", SecretAccessKey: secret, Roles: []string{"client"}},
		},
		Handler:      AdminHandler(f.manager),
		PingInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(rpc)
	defer httpServer.Close()
	defer rpc.Close(context.Background())
	dial := func(accessKey string) *cluster.RPCClient {
		client, err := cluster.DialRPC(ctx, httpServer.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: "writerlease-rpc", NodeID: "meta", AccessKeyID: accessKey, SecretAccessKey: secret})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	writer, admin := dial("client"), dial("admin")
	var list ListResult
	err = writer.Call(ctx, MethodList, ListRequest{}, &list)
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodePermissionDenied {
		t.Fatalf("non-admin list: %v", err)
	}
	if err = admin.Call(ctx, MethodList, ListRequest{}, &list); err != nil || len(list.Leases) != 1 || list.Leases[0].ID != record.ID {
		t.Fatalf("admin list: result=%+v error=%v", list, err)
	}
	var revoked RevokeResult
	if err = admin.Call(ctx, MethodRevoke, RevokeRequest{ID: record.ID, Epoch: record.Epoch, Reason: "omit observed fence"}, &revoked); !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeInvalidArgument {
		t.Fatalf("exact revoke without a fence: %v", err)
	}
	if err = admin.Call(ctx, MethodRevoke, RevokeRequest{ID: record.ID, Epoch: record.Epoch, Fence: record.Fence + 1, Reason: "stale observed fence"}, &revoked); !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeConflict {
		t.Fatalf("exact revoke with a mismatched non-zero fence: %v", err)
	}
	if err = admin.Call(ctx, MethodList, ListRequest{}, &list); err != nil || len(list.Leases) != 1 || list.Leases[0].ID != record.ID {
		t.Fatalf("mismatched fence mutated the lease: result=%+v error=%v", list, err)
	}
	if err = admin.Call(ctx, MethodRevoke, RevokeRequest{ID: record.ID, Epoch: record.Epoch, Fence: record.Fence, Reason: "rpc operator revoke"}, &revoked); err != nil || revoked.Revoked != 1 {
		t.Fatalf("admin revoke: result=%+v error=%v", revoked, err)
	}
	if err = admin.Call(ctx, MethodList, ListRequest{}, &list); err != nil || len(list.Leases) != 0 {
		t.Fatalf("list after revoke: result=%+v error=%v", list, err)
	}
}
