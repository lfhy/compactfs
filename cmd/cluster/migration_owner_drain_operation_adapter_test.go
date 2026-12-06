package clusterruntime

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationOwnerDrainOperationAdapterBeginsAndLeavesExplicitEnd(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("d", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	var held atomic.Bool
	var runCalls atomic.Int32
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent: parent,
		Quiesce: func(_ context.Context, callback func() error) error {
			held.Store(true)
			defer held.Store(false)
			return callback()
		},
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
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
	adapter := MigrationOwnerDrainOperationAdapter{Source: session}
	if err := adapter.Bind()(context.Background(), op, func(context.Context) error {
		runCalls.Add(1)
		if !held.Load() {
			t.Fatal("owner barrier was not held during run")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if runCalls.Load() != 1 || !held.Load() {
		t.Fatalf("run calls=%d held=%t; successful run must retain owner barrier", runCalls.Load(), held.Load())
	}
	if _, err := adapter.End(context.Background(), op); err != nil {
		t.Fatalf("explicit End: %v", err)
	}
	if held.Load() {
		t.Fatal("owner barrier remained held after explicit End")
	}
}

func TestMigrationOwnerDrainOperationAdapterRetainsAfterRunErrorAndRejectsBeginMismatch(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("e", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	wrong := op
	wrong.Token = strings.Repeat("f", 64)
	fence.OperationToken = wrong.Token
	var runCalls atomic.Int32
	var endCalls atomic.Int32
	session, err := NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent:  parent,
		Quiesce: func(_ context.Context, callback func() error) error { return callback() },
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &wrong}, nil
		},
		End: func(context.Context, cm.MigrationOperation) (cm.MigrationAdminResult, error) {
			endCalls.Add(1)
			return cm.MigrationAdminResult{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	adapter := MigrationOwnerDrainOperationAdapter{Source: session}
	if err := adapter.Bind()(context.Background(), op, func(context.Context) error {
		runCalls.Add(1)
		return nil
	}); !errors.Is(err, ErrMigrationRolloutProof) {
		t.Fatalf("mismatched Begin error=%v", err)
	}
	if runCalls.Load() != 0 || endCalls.Load() != 0 {
		t.Fatalf("mismatch callbacks run=%d end=%d", runCalls.Load(), endCalls.Load())
	}

	// A second source demonstrates that a run error leaves the exact hold for
	// an explicit retry/End instead of silently clearing the durable token.
	fence.OperationToken = token
	var held atomic.Bool
	session, err = NewMigrationOwnerDrainSession(MigrationOwnerDrainSessionConfig{
		Parent: parent,
		Quiesce: func(_ context.Context, callback func() error) error {
			held.Store(true)
			defer held.Store(false)
			return callback()
		},
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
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
	adapter.Source = session
	runErr := errors.New("rollback attempt incomplete")
	if err := adapter.Bind()(context.Background(), op, func(context.Context) error { return runErr }); !errors.Is(err, runErr) {
		t.Fatalf("run error=%v", err)
	}
	if !held.Load() {
		t.Fatal("run failure released owner barrier")
	}
	if _, err := adapter.End(context.Background(), op); err != nil {
		t.Fatalf("End after retryable run error: %v", err)
	}
}

func TestMigrationOwnerDrainOperationAdapterUsesRegistrySource(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := testOwnerDrainFence()
	digest, err := cm.MigrationFenceSHA256(fence)
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("1", 64)
	op := cm.MigrationOperation{MigrationID: fence.MigrationID, Token: token, FenceSHA256: digest}
	fence.OperationToken = token
	var held atomic.Bool
	registry, err := NewMigrationOwnerDrainRegistry(MigrationOwnerDrainRegistryConfig{
		Parent: parent,
		Begin: func(context.Context, string, string) (cm.MigrationAdminResult, error) {
			return cm.MigrationAdminResult{Fence: &fence, Operation: &op}, nil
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
	if err := registry.Activate(context.Background(), "adapter-registry-generation", MigrationOwnerDrainGenerationConfig{
		Quiesce: func(_ context.Context, callback func() error) error {
			held.Store(true)
			defer held.Store(false)
			return callback()
		},
	}); err != nil {
		t.Fatal(err)
	}
	adapter := MigrationOwnerDrainOperationAdapter{Source: registry}
	if err := adapter.Bind()(context.Background(), op, func(context.Context) error {
		if !held.Load() {
			t.Fatal("registry barrier was not held during run")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !held.Load() {
		t.Fatal("registry barrier released before explicit End")
	}
	if _, err := adapter.End(context.Background(), op); err != nil {
		t.Fatal(err)
	}
	if held.Load() {
		t.Fatal("registry barrier remained held after End")
	}
}
