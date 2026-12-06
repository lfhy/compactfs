package server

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

func TestMetaServerTargetStopHandlerInjection(t *testing.T) {
	want := errors.New("injected")
	called := false
	server := &MetaServer{TargetStopHandler: func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
		called = true
		return nil, want
	}}
	handler := server.migrationAdminHandler(nil, nil)
	_, err := handler(context.Background(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodHashiCorpTargetStop, json.RawMessage(`{}`))
	if !called || !errors.Is(err, want) {
		t.Fatalf("injected target stop handler called=%t err=%v", called, err)
	}
}

func TestMetaServerTargetStopAcceptedBuildsBoundHandler(t *testing.T) {
	dir := t.TempDir()
	server := &MetaServer{TargetStopAccepted: func(cm.HashiCorpTargetStopRequest) error { return nil }}
	handler, err := server.targetStopHandler(dir, "meta-a")
	if err != nil || handler == nil {
		t.Fatalf("callback-only target stop handler=%v err=%v", handler, err)
	}
}

func TestMetaMigrationAdminRoutesOperationsThroughGenerationRegistry(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source:      cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: "meta-route", NodeID: "meta-a", Incarnation: "generation-a", Epoch: 1, Last: 1, Committed: 1, Applied: 1, HeadHash: strings.Repeat("a", 32)},
	}
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("4", 64)
	operation := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	registry, err := clusterruntime.NewMigrationOwnerDrainRegistry(clusterruntime.MigrationOwnerDrainRegistryConfig{
		Parent: parent,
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
	defer registry.Close()
	if err := registry.Activate(context.Background(), "meta-generation-a", clusterruntime.MigrationOwnerDrainGenerationConfig{
		Quiesce: func(_ context.Context, callback func() error) error { return callback() },
	}); err != nil {
		t.Fatal(err)
	}
	handler := newMetaMigrationAdminHandlerWithOwnerDrain(nil, nil, func() *clusterruntime.MigrationOwnerDrainRegistry { return registry })
	principal := cluster.Principal{ID: "operator", Roles: []string{"admin"}}
	beginRaw, err := json.Marshal(cm.MigrationOperationBeginRequest{MigrationID: operation.MigrationID, Token: operation.Token})
	if err != nil {
		t.Fatal(err)
	}
	beginValue, err := handler(context.Background(), principal, cm.MethodMigrationOperationBegin, beginRaw)
	if err != nil {
		t.Fatalf("operation Begin route: %v", err)
	}
	if got, ok := beginValue.(cm.MigrationAdminResult); !ok || got.Operation == nil || *got.Operation != operation {
		t.Fatalf("operation Begin result=%T %+v", beginValue, beginValue)
	}
	endRaw, err := json.Marshal(cm.MigrationOperationEndRequest{Operation: operation})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(context.Background(), principal, cm.MethodMigrationOperationEnd, endRaw); err != nil {
		t.Fatalf("operation End route: %v", err)
	}
}
