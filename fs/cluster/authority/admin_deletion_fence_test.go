package authority

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/raft"
)

func openAdminDeletionFenceAuthority(t *testing.T) *Authority {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	a, err := Open(Config{
		Directory: filepath.Join(root, "authority"),
		ClusterID: "admin-fence-cluster", NodeID: "meta-1", PeerNodeID: "raft:admin-fence-cluster",
		Incarnation: "inc-1", Epoch: 1, Role: Follower, Weighted: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if err := a.Register("namespace", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	consensus := raft.Config{
		Directory: filepath.Join(root, "raft"), ClusterID: "admin-fence-cluster", NodeID: "meta-1",
		Members:         []raft.Member{{ID: "meta-1", Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(consensus); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(ctx, consensus, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	return a
}

func adminDeletionFenceCode(t *testing.T, err error, want string) {
	t.Helper()
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != want {
		t.Fatalf("error=%v want code %s", err, want)
	}
}

func TestAdminDeletionFenceHandlerReadsAndEndsOnlyTheExactFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	a := openAdminDeletionFenceAuthority(t)
	handler := AdminMigrationHandlerWithQuiesce(a, nil)
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	writer := cluster.Principal{ID: "writer", Roles: []string{"client"}}

	if _, err := handler(ctx, writer, MethodDeletionFenceStatus, json.RawMessage(`{}`)); err == nil {
		t.Fatal("non-admin read of the deletion fence was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodePermissionDenied)
	}

	value, err := handler(ctx, admin, MethodDeletionFenceStatus, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if result, ok := value.(DeletionFenceAdminResult); !ok || result.Fence != nil {
		t.Fatalf("status before begin=%T %+v", value, value)
	}
	if _, err := handler(ctx, admin, MethodDeletionFenceStatus, json.RawMessage(`{"extra":1}`)); err == nil {
		t.Fatal("non-empty status request was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeInvalidArgument)
	}

	fence, err := a.BeginDeletionFence(ctx, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.EndDeletionFence(context.WithoutCancel(ctx), fence.ID, fence.Epoch) }()
	value, err = handler(ctx, admin, MethodDeletionFenceStatus, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(DeletionFenceAdminResult)
	if !ok || result.Fence == nil || *result.Fence != fence {
		t.Fatalf("status after begin=%T %+v want=%+v", value, value, fence)
	}

	if _, err := handler(ctx, admin, MethodDeletionFenceEnd, json.RawMessage(`{}`)); err == nil {
		t.Fatal("end without an identity was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeInvalidArgument)
	}
	if _, err := handler(ctx, admin, MethodDeletionFenceEnd, json.RawMessage(`{"id":"`+fence.ID+`"}`)); err == nil {
		t.Fatal("end without an epoch was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeInvalidArgument)
	}
	if _, err := handler(ctx, admin, MethodDeletionFenceEnd, []byte(`{"id":"0123456789abcdef0123456789abcdef","epoch":`+jsonNumber(fence.Epoch)+`}`)); err == nil {
		t.Fatal("end with the wrong id was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeConflict)
	}
	if current, active := a.DeletionFenceState(); !active || current != fence {
		t.Fatalf("wrong-id end changed the fence: %+v active=%t", current, active)
	}
	if _, err := handler(ctx, admin, MethodDeletionFenceEnd, []byte(`{"id":"`+fence.ID+`","epoch":`+jsonNumber(fence.Epoch+1)+`}`)); err == nil {
		t.Fatal("end with the wrong epoch was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeConflict)
	}
	if current, active := a.DeletionFenceState(); !active || current != fence {
		t.Fatalf("wrong-epoch end changed the fence: %+v active=%t", current, active)
	}

	value, err = handler(ctx, admin, MethodDeletionFenceEnd, []byte(`{"id":"`+fence.ID+`","epoch":`+jsonNumber(fence.Epoch)+`}`))
	if err != nil {
		t.Fatalf("exact end: %v", err)
	}
	if result, ok := value.(DeletionFenceAdminResult); !ok || result.Fence != nil {
		t.Fatalf("exact end result=%T %+v", value, value)
	}
	if _, active := a.DeletionFenceState(); active {
		t.Fatal("exact end did not clear the applied fence")
	}
	// Repeating the same exact end is an idempotent acknowledgement, not a
	// licence to clear a different fence.
	if _, err := handler(ctx, admin, MethodDeletionFenceEnd, []byte(`{"id":"`+fence.ID+`","epoch":`+jsonNumber(fence.Epoch)+`}`)); err != nil {
		t.Fatalf("idempotent exact end: %v", err)
	}
	if _, err := handler(ctx, admin, MethodDeletionFenceEnd, []byte(`{"id":"fedcba9876543210fedcba9876543210","epoch":`+jsonNumber(fence.Epoch)+`}`)); err == nil {
		t.Fatal("end of an unknown fence was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeConflict)
	}
}

func jsonNumber(value uint64) string {
	raw, _ := json.Marshal(value)
	return string(raw)
}

func TestAdminDeletionFenceHandlerFailsClosedWithoutAuthority(t *testing.T) {
	handler := AdminMigrationHandlerWithQuiesce(nil, nil)
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	if _, err := handler(t.Context(), admin, MethodDeletionFenceStatus, json.RawMessage(`{}`)); err == nil {
		t.Fatal("status without an Authority was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeUnavailable)
	}
	if _, err := handler(t.Context(), admin, MethodDeletionFenceEnd, json.RawMessage(`{"id":"0123456789abcdef0123456789abcdef","epoch":1}`)); err == nil {
		t.Fatal("end without an Authority was accepted")
	} else {
		adminDeletionFenceCode(t, err, cluster.CodeUnavailable)
	}
}
