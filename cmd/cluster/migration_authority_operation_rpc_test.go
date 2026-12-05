package clusterruntime

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationAuthorityOperationRPCBindsBeginEndAndStatus(t *testing.T) {
	baseFence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source:      cm.MigrationCut{Engine: cm.EngineHashiCorpRaft, EngineVersion: cm.EngineVersionV1, ClusterID: "rpc-operation", NodeID: "authority-1", Incarnation: "inc-1", Epoch: 7},
	}
	fenceSHA, err := cm.MigrationFenceSHA256(baseFence)
	if err != nil {
		t.Fatal(err)
	}
	operation := cm.MigrationOperation{MigrationID: baseFence.MigrationID, Token: strings.Repeat("a", 64), FenceSHA256: fenceSHA}
	var mu sync.Mutex
	active := false
	handler := func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
		mu.Lock()
		defer mu.Unlock()
		fence := baseFence
		switch method {
		case cm.MethodMigrationOperationBegin:
			var request cm.MigrationOperationBeginRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, err
			}
			fence.OperationToken = request.Token
			active = true
			resultOperation := operation
			return cm.MigrationAdminResult{Fence: &fence, Operation: &resultOperation}, nil
		case cm.MethodMigrationStatus:
			result := cm.MigrationAdminResult{Fence: &fence}
			if active {
				fence.OperationToken = operation.Token
				result.Fence = &fence
				resultOperation := operation
				result.Operation = &resultOperation
			}
			return result, nil
		case cm.MethodMigrationOperationEnd:
			var request cm.MigrationOperationEndRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, err
			}
			if request.Operation != operation {
				t.Fatalf("server received operation=%+v want=%+v", request.Operation, operation)
			}
			active = false
			return cm.MigrationAdminResult{Fence: &fence}, nil
		default:
			t.Fatalf("unexpected RPC method %q", method)
			return nil, nil
		}
	}
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "rpc-operation", NodeID: "authority-1", PingInterval: time.Hour,
		Keys: map[string]cluster.Identity{"admin": {Principal: "admin", SecretAccessKey: strings.Repeat("s", 32), Roles: []string{"admin"}}}, Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() {
		httpServer.Close()
		_ = server.Close(context.Background())
	})
	client := MigrationAuthorityOperationRPC{Endpoint: httpServer.URL, RPC: cluster.RPCClientConfig{ClusterID: "rpc-operation", NodeID: "authority-1", AccessKeyID: "admin", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := client.Begin(ctx, operation); err != nil {
		t.Fatalf("begin: %v", err)
	}
	status, err := client.Status(ctx)
	if err != nil || status.Operation == nil || status.Operation.Token != operation.Token {
		t.Fatalf("active status=%+v err=%v", status, err)
	}
	if _, err := client.End(ctx, operation); err != nil {
		t.Fatalf("end: %v", err)
	}
	status, err = client.Status(ctx)
	if err != nil || status.Operation != nil || status.Fence == nil || status.Fence.OperationToken != "" {
		t.Fatalf("ended status=%+v err=%v", status, err)
	}
}
