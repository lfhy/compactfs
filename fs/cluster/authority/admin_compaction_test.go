package authority

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestAdminRaftWALCompactionHandlerDisabledNeverCompacts(t *testing.T) {
	calls := 0
	handler := adminRaftWALCompactionHandler(false, func(context.Context) (RaftWALCompaction, error) {
		calls++
		return RaftWALCompaction{}, nil
	})
	for name, request := range map[string]struct {
		principal cluster.Principal
		method    string
		raw       json.RawMessage
	}{
		"admin": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    MethodRaftWALCompaction, raw: json.RawMessage(`{}`),
		},
		"non-admin": {
			principal: cluster.Principal{ID: "writer", Roles: []string{"client"}},
			method:    MethodRaftWALCompaction, raw: json.RawMessage(`{}`),
		},
		"wrong-method": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    "authority.raft", raw: json.RawMessage(`{}`),
		},
		"nonempty-body": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    MethodRaftWALCompaction, raw: json.RawMessage(`{"index":42}`),
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := handler(context.Background(), request.principal, request.method, request.raw)
			var rpcErr *cluster.RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeNotFound {
				t.Fatalf("disabled handler error=%v", err)
			}
		})
	}
	if calls != 0 {
		t.Fatalf("disabled handler invoked compaction %d times", calls)
	}
}

func TestAdminSnapshotHandlerDoesNotCompactWAL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	node := openLocalSnapshotNode(t, ctx, directory, true, false)
	commitLocalSnapshotValue(t, ctx, node.authority, "alpha", "alpha-1")
	commitLocalSnapshotValue(t, ctx, node.authority, "beta", "beta-1")
	waitLocalSnapshotApplied(t, ctx, node.authority, 2)

	value, err := AdminSnapshotHandler(node.authority)(ctx,
		cluster.Principal{ID: "operator", Roles: []string{"admin"}},
		MethodSnapshotCreate, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(SnapshotCreateResult)
	if !ok || result.Generation == 0 || result.LastIncludedIndex == 0 {
		t.Fatalf("snapshot result=%T %+v", value, value)
	}
	closeCompactionTestNode(t, node)

	wal := inspectCompactionTestWAL(t, directory)
	if wal.MarkerFound || !wal.HasLog || wal.First != 1 || wal.Last < result.LastIncludedIndex {
		t.Fatalf("snapshot creation changed the Raft WAL prefix: %+v snapshot=%+v", wal, result)
	}
}

func TestAdminRaftWALCompactionHandlerRejectsInvalidRequests(t *testing.T) {
	calls := 0
	handler := adminRaftWALCompactionHandler(true, func(context.Context) (RaftWALCompaction, error) {
		calls++
		return RaftWALCompaction{}, nil
	})
	tests := map[string]struct {
		principal cluster.Principal
		method    string
		raw       json.RawMessage
		code      string
	}{
		"non-admin": {
			principal: cluster.Principal{ID: "writer", Roles: []string{"client"}},
			method:    MethodRaftWALCompaction, raw: json.RawMessage(`{}`), code: cluster.CodePermissionDenied,
		},
		"wrong-method": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    "authority.raft", raw: json.RawMessage(`{}`), code: cluster.CodeNotFound,
		},
		"unknown-field": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    MethodRaftWALCompaction, raw: json.RawMessage(`{"index":42}`), code: cluster.CodeInvalidArgument,
		},
		"null": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    MethodRaftWALCompaction, raw: json.RawMessage(`null`), code: cluster.CodeInvalidArgument,
		},
		"trailing-value": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    MethodRaftWALCompaction, raw: json.RawMessage(`{} {}`), code: cluster.CodeInvalidArgument,
		},
		"empty-body": {
			principal: cluster.Principal{ID: "operator", Roles: []string{"admin"}},
			method:    MethodRaftWALCompaction, raw: nil, code: cluster.CodeInvalidArgument,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := handler(context.Background(), test.principal, test.method, test.raw)
			var rpcErr *cluster.RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != test.code {
				t.Fatalf("error=%v want code %s", err, test.code)
			}
		})
	}
	if calls != 0 {
		t.Fatalf("invalid requests invoked compaction %d times", calls)
	}
}

func TestAdminRaftWALCompactionHandlerRestoresProofAndIsIdempotent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	snapshot, _ := prepareCompactionTestDirectory(t, ctx, directory)
	node := openLocalSnapshotNode(t, ctx, directory, false, true)
	defer closeCompactionTestNode(t, node)
	waitLocalSnapshotApplied(t, ctx, node.authority, 3)

	handler := AdminRaftWALCompactionHandler(node.authority, true)
	principal := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	call := func() RaftWALCompaction {
		t.Helper()
		value, err := handler(ctx, principal, MethodRaftWALCompaction, json.RawMessage(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		result, ok := value.(RaftWALCompaction)
		if !ok {
			t.Fatalf("result type %T", value)
		}
		if result.CompactedThrough != snapshot.LastIncludedIndex || result.CompactedTerm != snapshot.LastIncludedTerm ||
			result.SnapshotGeneration != snapshot.Generation || result.RetainedFirst != snapshot.LastIncludedIndex+1 ||
			result.LeaderTerm == 0 || result.DurableCommit < result.CompactedThrough || result.RaftApplied < result.CompactedThrough {
			t.Fatalf("compaction result=%+v snapshot=%+v", result, snapshot)
		}
		return result
	}

	first := call()
	second := call()
	if second.CompactedThrough != first.CompactedThrough || second.CompactedTerm != first.CompactedTerm ||
		second.SnapshotGeneration != first.SnapshotGeneration || second.RetainedFirst != first.RetainedFirst {
		t.Fatalf("handler repeat expanded the boundary: first=%+v second=%+v", first, second)
	}
}

func TestAdminRaftWALCompactionHandlerFailsClosedWithoutAuthority(t *testing.T) {
	_, err := AdminRaftWALCompactionHandler(nil, true)(context.Background(),
		cluster.Principal{ID: "operator", Roles: []string{"admin"}},
		MethodRaftWALCompaction, json.RawMessage(`{}`))
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("nil authority error=%v", err)
	}
}
