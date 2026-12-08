package auth

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthMigrationAdminMethodClassification(t *testing.T) {
	for _, method := range []string{
		cm.MethodMigrationFence, cm.MethodMigrationFenceBegin, cm.MethodMigrationClear, cm.MethodMigrationStatus,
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

func TestAuthMigrationAdminOwnerDrainRouteUsesSessionOperations(t *testing.T) {
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source:      cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: "c", NodeID: "n", Incarnation: "i", Epoch: 1, Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("a", 32)},
	}
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("b", 64)
	fence.OperationToken = token
	operation := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	session, err := clusterruntime.NewMigrationOwnerDrainSession(clusterruntime.MigrationOwnerDrainSessionConfig{
		Parent:  context.Background(),
		Quiesce: func(_ context.Context, callback func() error) error { return callback() },
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &operation}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			ended := fence
			ended.OperationToken = ""
			return cm.MigrationAdminResult{Fence: &ended}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	handler := authMigrationAdminWithOwnerDrain(nil, nil, func() *clusterruntime.MigrationOwnerDrainSession { return session })
	admin := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	beginRaw, err := json.Marshal(cm.MigrationOperationBeginRequest{MigrationID: operation.MigrationID, Token: operation.Token})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(context.Background(), admin, cm.MethodMigrationOperationBegin, beginRaw)
	if err != nil {
		t.Fatal(err)
	}
	begin, ok := value.(cm.MigrationAdminResult)
	if !ok || begin.Operation == nil || *begin.Operation != operation {
		t.Fatalf("begin value=%T %+v", value, value)
	}
	endRaw, err := json.Marshal(cm.MigrationOperationEndRequest{Operation: operation})
	if err != nil {
		t.Fatal(err)
	}
	value, err = handler(context.Background(), admin, cm.MethodMigrationOperationEnd, endRaw)
	if err != nil {
		t.Fatal(err)
	}
	end, ok := value.(cm.MigrationAdminResult)
	if !ok || end.Fence == nil || end.Fence.OperationToken != "" {
		t.Fatalf("end value=%T %+v", value, value)
	}
}
