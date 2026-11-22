package authority

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestAdminSnapshotHandlerCreatesParticipantCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	node := openLocalSnapshotNode(t, ctx, t.TempDir(), true, false)
	defer node.authority.Close()
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "one")
	commitLocalSnapshotValue(t, ctx, node.authority, "beta", "two")
	waitLocalSnapshotApplied(t, ctx, node.authority, 2)

	handler := AdminSnapshotHandler(node.authority)
	value, err := handler(ctx, cluster.Principal{ID: "operator", Roles: []string{"admin"}}, MethodSnapshotCreate, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(SnapshotCreateResult)
	if !ok {
		t.Fatalf("result type %T", value)
	}
	status := node.authority.RaftStatus()
	if result.Generation != 1 || result.LastIncludedIndex != status.Applied || result.LastIncludedTerm == 0 ||
		result.Commit < result.LastIncludedIndex || result.Applied != result.LastIncludedIndex ||
		result.Bytes <= 0 || len(result.SHA256) != 64 {
		t.Fatalf("snapshot result=%+v raft=%+v", result, status)
	}

	for name, testcase := range map[string]struct {
		principal cluster.Principal
		method    string
		raw       json.RawMessage
		code      string
	}{
		"non-admin": {
			principal: cluster.Principal{ID: "client", Roles: []string{"client"}},
			method:    MethodSnapshotCreate, raw: json.RawMessage(`{}`), code: cluster.CodePermissionDenied,
		},
		"unknown-method": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    "authority.snapshot.install", raw: json.RawMessage(`{}`), code: cluster.CodeNotFound,
		},
		"unknown-field": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    MethodSnapshotCreate, raw: json.RawMessage(`{"path":"/tmp/user"}`), code: cluster.CodeInvalidArgument,
		},
		"trailing-value": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    MethodSnapshotCreate, raw: json.RawMessage(`{} {}`), code: cluster.CodeInvalidArgument,
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := handler(ctx, testcase.principal, testcase.method, testcase.raw)
			var rpcErr *cluster.RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != testcase.code {
				t.Fatalf("error=%v want code %s", err, testcase.code)
			}
		})
	}
}

func TestAdminSnapshotHandlerFailsClosedWithoutAuthority(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := AdminSnapshotHandler(nil)(ctx,
		cluster.Principal{ID: "operator", Roles: []string{"admin"}},
		MethodSnapshotCreate, json.RawMessage(`{}`))
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("nil authority error=%v", err)
	}
}

func TestAdminSnapshotHandlerFailsClosedWithoutLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, err := Open(localSnapshotAuthorityConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	_, err = AdminSnapshotHandler(a)(ctx,
		cluster.Principal{ID: "operator", Roles: []string{"admin"}},
		MethodSnapshotCreate, json.RawMessage(`{}`))
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("inactive authority error=%v", err)
	}
}
