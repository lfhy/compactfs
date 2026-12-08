package server

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

// TestMetaDurableFenceBeginResumesCommittedEvidence covers the recovery route
// used when the serving Files generation retired itself through the fence: the
// exact durable fence, operation and canonical owner evidence must be returned
// without reopening a generation or inventing a new proof.
func TestMetaDurableFenceBeginResumesCommittedEvidence(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	cfg := cm.Config{
		Directory: filepath.Join(root, "authority"), ClusterID: "meta-recovery-cluster",
		NodeID: "meta-a", PeerNodeID: "raft:meta-a", Incarnation: "incarnation-a", Epoch: 1,
		Role: cm.Leader, Weighted: true, ReplicationTimeout: 2 * time.Second,
	}
	a, err := cm.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	raftConfig := raft.Config{
		Directory: filepath.Join(root, "raft"), ClusterID: cfg.ClusterID, NodeID: cfg.NodeID,
		Members:         []raft.Member{{ID: cfg.NodeID, Weight: 1, Priority: 100}},
		ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	if err := a.StartWeightedRaft(ctx, raftConfig, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("authority did not activate: %+v", a.Status())
	}
	template := cm.NewMigrationFenceTemplate(strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32),
		cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1})
	token := strings.Repeat("a", 64)
	evidence := json.RawMessage(`{"namespaces":[{"mutation_ops":0,"namespace_id":"root"}],"node_id":"meta-a","version":1}`)
	operation, err := a.FenceAndBeginMigrationOperationWithEvidence(ctx, template, token, evidence)
	if err != nil {
		t.Fatalf("fence and begin with evidence: %v", err)
	}
	result, err := metaDurableFenceBegin(a, template, token)
	if err != nil {
		t.Fatalf("durable fence begin recovery: %v", err)
	}
	if result.Fence == nil || !cm.MigrationFenceIdentityEqual(*result.Fence, template) || result.Fence.OperationToken != token {
		t.Fatalf("recovered fence drift: %+v", result.Fence)
	}
	if result.Operation == nil || *result.Operation != operation {
		t.Fatalf("recovered operation=%+v want=%+v", result.Operation, operation)
	}
	if !result.Quiesced || result.ProofVersion != cm.MigrationProofVersion || string(result.QuiesceEvidence) != string(evidence) {
		t.Fatalf("recovered evidence drift: %+v", result)
	}
	if _, err := metaDurableFenceBegin(a, template, strings.Repeat("b", 64)); err == nil {
		t.Fatal("wrong token resumed a durable fence hold")
	}
	other := template
	other.NativeMigrationID = strings.Repeat("4", 32)
	if _, err := metaDurableFenceBegin(a, other, token); err == nil {
		t.Fatal("different fence identity resumed a durable fence hold")
	}
	registry, err := clusterruntime.NewMigrationOwnerDrainRegistry(clusterruntime.MigrationOwnerDrainRegistryConfig{
		Parent: t.Context(),
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{}, clusterruntime.ErrMigrationOwnerDrainGenerationNotFound
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{}, clusterruntime.ErrMigrationOwnerDrainOperationNotFound
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	handler := newMetaMigrationAdminHandlerWithOwnerDrain(a, nil, func() *clusterruntime.MigrationOwnerDrainRegistry { return registry })
	beginRaw, err := json.Marshal(cm.MigrationOperationBeginRequest{MigrationID: operation.MigrationID, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	beginValue, err := handler(t.Context(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationOperationBegin, beginRaw)
	if err != nil {
		t.Fatalf("owner-drain Begin after generation retirement: %v", err)
	}
	beginResult, ok := beginValue.(cm.MigrationAdminResult)
	if !ok || beginResult.Operation == nil || *beginResult.Operation != operation || beginResult.Fence == nil || beginResult.Fence.OperationToken != token {
		t.Fatalf("durable operation Begin result=%T %+v", beginValue, beginValue)
	}
	if !beginResult.Quiesced || beginResult.ProofVersion != cm.MigrationProofVersion || string(beginResult.QuiesceEvidence) != string(evidence) {
		t.Fatalf("durable operation Begin evidence drift: %+v", beginResult)
	}
	foreignRaw, err := json.Marshal(cm.MigrationOperationBeginRequest{MigrationID: operation.MigrationID, Token: strings.Repeat("b", 64)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(t.Context(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationOperationBegin, foreignRaw); err == nil {
		t.Fatal("retired generation Begin accepted a foreign token")
	}
	endRaw, err := json.Marshal(cm.MigrationOperationEndRequest{Operation: operation})
	if err != nil {
		t.Fatal(err)
	}
	endValue, err := handler(t.Context(), cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationOperationEnd, endRaw)
	if err != nil {
		t.Fatalf("inactive durable operation End after registry loss: %v", err)
	}
	endResult, ok := endValue.(cm.MigrationAdminResult)
	if !ok || endResult.Fence == nil || endResult.Fence.OperationToken != "" || endResult.Operation != nil {
		t.Fatalf("durable operation End result=%T %+v", endValue, endValue)
	}
	if status := a.Status(); status.Active {
		t.Fatalf("durable operation End activated a fenced runtime: %+v", status)
	}
}
