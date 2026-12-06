package auth

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthMigrationAdminMethodClassification(t *testing.T) {
	for _, method := range []string{
		cm.MethodMigrationFence, cm.MethodMigrationClear, cm.MethodMigrationStatus,
		cm.MethodMigrationOperationBegin, cm.MethodMigrationOperationEnd, cm.MethodMigrationCaptureSource,
		cm.MethodHashiCorpTargetStop,
	} {
		if !isAuthMigrationAdminMethod(method) {
			t.Fatalf("missing Auth migration admin route %q", method)
		}
	}
	for _, method := range []string{"authority.migration.operation.begin.extra", "authority.migration.unknown", "authority.raft"} {
		if isAuthMigrationAdminMethod(method) {
			t.Fatalf("overbroad Auth migration admin route %q", method)
		}
	}
}

func TestAuthMigrationAdminTargetStopRouteRequiresSupervisorHandler(t *testing.T) {
	handler := authMigrationAdmin(nil, nil)
	_, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodHashiCorpTargetStop, json.RawMessage(`{}`))
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("missing target stop handler err=%v", err)
	}
	want := errors.New("queued")
	called := false
	handler = authMigrationAdmin(nil, nil, func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
		called = true
		return nil, want
	})
	_, err = handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodHashiCorpTargetStop, json.RawMessage(`{}`))
	if !called || !errors.Is(err, want) {
		t.Fatalf("target stop handler called=%t err=%v", called, err)
	}
}

func TestAuthServerTargetStopHandlerInjection(t *testing.T) {
	want := errors.New("injected")
	called := false
	server := &AuthServer{TargetStopHandler: func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
		called = true
		return nil, want
	}}
	handler := server.migrationAdminHandler(nil, nil)
	_, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodHashiCorpTargetStop, json.RawMessage(`{}`))
	if !called || !errors.Is(err, want) {
		t.Fatalf("injected target stop handler called=%t err=%v", called, err)
	}
}

func TestAuthServerTargetStopAcceptedBuildsBoundHandler(t *testing.T) {
	server := &AuthServer{TargetStopAccepted: func(cm.HashiCorpTargetStopRequest) error { return nil }}
	handler, err := server.targetStopHandler(t.TempDir(), "auth-a")
	if err != nil || handler == nil {
		t.Fatalf("callback-only target stop handler=%v err=%v", handler, err)
	}
}
