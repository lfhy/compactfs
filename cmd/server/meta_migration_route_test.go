package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMetaMigrationAdminTargetStopRouteRequiresSupervisorHandler(t *testing.T) {
	handler := newMetaMigrationAdminHandler(nil, nil)
	_, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodHashiCorpTargetStop, json.RawMessage(`{}`))
	var rpcErr *cluster.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
		t.Fatalf("missing target stop handler err=%v", err)
	}
	want := errors.New("queued")
	called := false
	handler = newMetaMigrationAdminHandler(nil, nil, func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
		called = true
		return nil, want
	})
	_, err = handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodHashiCorpTargetStop, json.RawMessage(`{}`))
	if !called || !errors.Is(err, want) {
		t.Fatalf("target stop handler called=%t err=%v", called, err)
	}
}
