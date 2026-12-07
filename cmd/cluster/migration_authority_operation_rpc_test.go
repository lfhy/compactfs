package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"reflect"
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

func TestMigrationAuthorityOperationRPCOwnerDrainCallbackOrdersRemoteOwnerHold(t *testing.T) {
	baseFence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source:      cm.MigrationCut{Engine: cm.EngineHashiCorpRaft, EngineVersion: cm.EngineVersionV1, ClusterID: "owner-drain-rpc", NodeID: "authority-1", Incarnation: "inc-1", Epoch: 7},
	}
	fenceSHA, err := cm.MigrationFenceSHA256(baseFence)
	if err != nil {
		t.Fatal(err)
	}
	operation := cm.MigrationOperation{MigrationID: baseFence.MigrationID, Token: strings.Repeat("a", 64), FenceSHA256: fenceSHA}
	var mu sync.Mutex
	active := false
	events := make([]string, 0, 3)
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
			if request.MigrationID != operation.MigrationID || request.Token != operation.Token {
				return nil, fmt.Errorf("invalid owner-drain begin request")
			}
			if !active {
				active = true
				events = append(events, "begin")
			} else {
				events = append(events, "begin-reenter")
			}
			fence.OperationToken = operation.Token
			resultOperation := operation
			return cm.MigrationAdminResult{Fence: &fence, Operation: &resultOperation}, nil
		case cm.MethodMigrationStatus:
			if active {
				fence.OperationToken = operation.Token
				resultOperation := operation
				return cm.MigrationAdminResult{Fence: &fence, Operation: &resultOperation}, nil
			}
			return cm.MigrationAdminResult{Fence: &fence}, nil
		case cm.MethodMigrationOperationEnd:
			var request cm.MigrationOperationEndRequest
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, err
			}
			if request.Operation != operation || !active {
				return nil, fmt.Errorf("invalid owner-drain end request")
			}
			events = append(events, "end")
			active = false
			return cm.MigrationAdminResult{Fence: &fence}, nil
		default:
			return nil, fmt.Errorf("unexpected RPC method %q", method)
		}
	}
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "owner-drain-rpc", NodeID: "authority-1", PingInterval: time.Hour,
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
	client := MigrationAuthorityOperationRPC{Endpoint: httpServer.URL, RPC: cluster.RPCClientConfig{ClusterID: "owner-drain-rpc", NodeID: "authority-1", AccessKeyID: "admin", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ownerDrain := client.OwnerDrainCallback(operation)
	err = ownerDrain(ctx, operation, func(runCtx context.Context) error {
		if _, err := client.Begin(runCtx, operation); err != nil {
			return err
		}
		mu.Lock()
		inside := active
		events = append(events, "target")
		mu.Unlock()
		if !inside {
			return fmt.Errorf("remote owner barrier was not active during target callback")
		}
		_, err := client.End(runCtx, operation)
		return err
	})
	if err != nil {
		t.Fatalf("owner-drain callback: %v", err)
	}
	mu.Lock()
	gotEvents := append([]string(nil), events...)
	stillActive := active
	mu.Unlock()
	if stillActive {
		t.Fatal("remote owner operation remained active after End")
	}
	if want := []string{"begin", "target", "end"}; !reflect.DeepEqual(gotEvents, want) {
		t.Fatalf("owner-drain events=%v want=%v", gotEvents, want)
	}

	// A retry in a new coordinator process must re-enter the owner barrier
	// while the durable Authority operation is still active. The callback does
	// not call Begin itself; OwnerDrainCallback must do so before run.
	mu.Lock()
	active = true
	events = events[:0]
	mu.Unlock()
	if err := ownerDrain(ctx, operation, func(context.Context) error {
		mu.Lock()
		defer mu.Unlock()
		if !active {
			return fmt.Errorf("remote owner operation was not active during retry")
		}
		events = append(events, "retry-target")
		return nil
	}); err != nil {
		t.Fatalf("owner-drain active retry: %v", err)
	}
	mu.Lock()
	gotEvents = append([]string(nil), events...)
	mu.Unlock()
	if want := []string{"begin-reenter", "retry-target"}; !reflect.DeepEqual(gotEvents, want) {
		t.Fatalf("active retry events=%v want=%v", gotEvents, want)
	}
	if _, err := client.End(ctx, operation); err != nil {
		t.Fatalf("end active retry: %v", err)
	}
}

func TestMigrationAuthorityOperationRPCOwnerDrainCallbackLeavesInitialOrEndedBeginToExecutor(t *testing.T) {
	baseFence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("4", 32), AuthorityMigrationID: strings.Repeat("5", 32), NativeMigrationID: strings.Repeat("6", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source:      cm.MigrationCut{Engine: cm.EngineHashiCorpRaft, EngineVersion: cm.EngineVersionV1, ClusterID: "owner-drain-ended", NodeID: "authority-1", Incarnation: "inc-1", Epoch: 7},
	}
	fenceSHA, err := cm.MigrationFenceSHA256(baseFence)
	if err != nil {
		t.Fatal(err)
	}
	operation := cm.MigrationOperation{MigrationID: baseFence.MigrationID, Token: strings.Repeat("b", 64), FenceSHA256: fenceSHA}
	var calls sync.Mutex
	beginCalls := 0
	var statusOperation *cm.MigrationOperation
	handler := func(_ context.Context, _ cluster.Principal, method string, _ json.RawMessage) (any, error) {
		calls.Lock()
		defer calls.Unlock()
		if method == cm.MethodMigrationStatus {
			if statusOperation != nil {
				fence := baseFence
				fence.OperationToken = statusOperation.Token
				operationCopy := *statusOperation
				return cm.MigrationAdminResult{Fence: &fence, Operation: &operationCopy}, nil
			}
			return cm.MigrationAdminResult{Fence: &baseFence}, nil
		}
		if method == cm.MethodMigrationOperationBegin {
			beginCalls++
		}
		return nil, fmt.Errorf("unexpected method %q", method)
	}
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "owner-drain-ended", NodeID: "authority-1", PingInterval: time.Hour,
		Keys: map[string]cluster.Identity{"admin": {Principal: "admin", SecretAccessKey: strings.Repeat("s", 32), Roles: []string{"admin"}}}, Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() { httpServer.Close(); _ = server.Close(context.Background()) })
	client := MigrationAuthorityOperationRPC{Endpoint: httpServer.URL, RPC: cluster.RPCClientConfig{ClusterID: "owner-drain-ended", NodeID: "authority-1", AccessKeyID: "admin", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour}}
	if err := client.OwnerDrainCallback(operation)(t.Context(), operation, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("ended owner-drain callback: %v", err)
	}
	calls.Lock()
	gotBeginCalls := beginCalls
	calls.Unlock()
	if gotBeginCalls != 0 {
		t.Fatalf("adapter called Begin for an absent operation: %d", gotBeginCalls)
	}
	wrong := operation
	wrong.Token = strings.Repeat("c", 64)
	calls.Lock()
	statusOperation = &wrong
	calls.Unlock()
	if err := client.OwnerDrainCallback(operation)(t.Context(), operation, func(context.Context) error {
		t.Fatal("run called for mismatched active operation")
		return nil
	}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("mismatched active operation error=%v", err)
	}
}

func TestMigrationAuthorityOperationRPCOwnerDrainCallbackRejectsInvalidInputs(t *testing.T) {
	valid := cm.MigrationOperation{MigrationID: strings.Repeat("1", 32), Token: strings.Repeat("a", 64), FenceSHA256: strings.Repeat("b", 64)}
	validClient := MigrationAuthorityOperationRPC{Endpoint: "https://authority.example"}
	tests := []struct {
		name   string
		client MigrationAuthorityOperationRPC
		bound  cm.MigrationOperation
		got    cm.MigrationOperation
		ctx    context.Context
		run    func(context.Context) error
		want   error
	}{
		{name: "nil context", client: validClient, bound: valid, got: valid, run: func(context.Context) error { t.Fatal("run called"); return nil }, want: ErrMigrationRolloutState},
		{name: "nil run", client: validClient, bound: valid, got: valid, ctx: context.Background(), want: ErrMigrationRolloutState},
		{name: "operation mismatch", client: validClient, bound: valid, got: cm.MigrationOperation{MigrationID: valid.MigrationID, Token: strings.Repeat("c", 64), FenceSHA256: valid.FenceSHA256}, ctx: context.Background(), run: func(context.Context) error { t.Fatal("run called"); return nil }, want: ErrMigrationRolloutProof},
		{name: "invalid operation", client: validClient, bound: cm.MigrationOperation{}, got: cm.MigrationOperation{}, ctx: context.Background(), run: func(context.Context) error { t.Fatal("run called"); return nil }, want: ErrMigrationRolloutState},
		{name: "missing endpoint", client: MigrationAuthorityOperationRPC{}, bound: valid, got: valid, ctx: context.Background(), run: func(context.Context) error { t.Fatal("run called"); return nil }, want: ErrMigrationRolloutState},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.ctx == nil {
				tc.ctx = nil
			}
			err := tc.client.OwnerDrainCallback(tc.bound)(tc.ctx, tc.got, tc.run)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error=%v want=%v", err, tc.want)
			}
		})
	}
}

func TestMigrationAuthorityOperationRPCProofRequiresBoundEvidence(t *testing.T) {
	baseFence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source:      cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, ClusterID: "proof-rpc", NodeID: "authority-1", Incarnation: "inc-1", Epoch: 7},
	}
	fenceSHA, err := cm.MigrationFenceSHA256(baseFence)
	if err != nil {
		t.Fatal(err)
	}
	operation := cm.MigrationOperation{MigrationID: baseFence.MigrationID, Token: strings.Repeat("a", 64), FenceSHA256: fenceSHA}
	handler := func(_ context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method != cm.MethodMigrationOperationProof {
			return nil, fmt.Errorf("unexpected method %q", method)
		}
		var request cm.MigrationOperationProofRequest
		if err := json.Unmarshal(raw, &request); err != nil {
			return nil, err
		}
		fence := baseFence
		fence.OperationToken = operation.Token
		got := request.Operation
		return cm.MigrationAdminResult{Fence: &fence, Operation: &got, Quiesced: true, ProofVersion: cm.MigrationProofVersion, QuiesceEvidence: json.RawMessage(`{"owner":"held"}`)}, nil
	}
	server, err := cluster.NewRPCServer(cluster.RPCServerConfig{
		ClusterID: "proof-rpc", NodeID: "authority-1", PingInterval: time.Hour,
		Keys: map[string]cluster.Identity{"admin": {Principal: "admin", SecretAccessKey: strings.Repeat("s", 32), Roles: []string{"admin"}}}, Handler: handler,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(func() { httpServer.Close(); _ = server.Close(context.Background()) })
	client := MigrationAuthorityOperationRPC{Endpoint: httpServer.URL, RPC: cluster.RPCClientConfig{ClusterID: "proof-rpc", NodeID: "authority-1", AccessKeyID: "admin", SecretAccessKey: strings.Repeat("s", 32), PingInterval: time.Hour}}
	if result, err := client.Proof(context.Background(), operation); err != nil || string(result.QuiesceEvidence) != `{"owner":"held"}` {
		t.Fatalf("proof result=%+v err=%v", result, err)
	}
}
